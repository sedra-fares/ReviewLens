package reviewlens.llm

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.mongodb.scala.bson.Document
import reviewlens.llm.LlmClient.Completion
import reviewlens.llm.LlmModels._
import reviewlens.llm.ReportGenerator._

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

object ReportGeneratorTest {
  private val mapper = new ObjectMapper()
  private val feature = FeatureScope("DEMO", "battery")
  private val general = GeneralScope("DEMO")
  private val fixtureStatistics = ReportStatistics(40, 17, 0)
  private val model = LlmConfig.DefaultModel

  private def doc(id: String, sentiment: Sentiment, text: String): Document =
    Document("feedback_type" -> "general", "feedback_id" -> id, "sentiment" -> sentiment.label, "excerpt" -> text, "user_id" -> "private-user")

  def main(args: Array[String]): Unit = {
    verifySelection()
    verifyPrivacy()
    verifyGeneration()
    verifyProductBatches()
    println("PASS feedback scope, ordering, limits, redaction, generation, and typed failure regressions")
  }

  private def verifySelection(): Unit = {
    def fields(query: org.bson.BsonDocument): Map[String, org.bson.BsonValue] = {
      if (query.containsKey("$and"))
        query.getArray("$and").asScala.flatMap(item => fields(item.asDocument())).toMap
      else query.asScala.toMap
    }
    val featureExpected = org.bson.BsonDocument.parse(
      """{"parent_asin":"DEMO","feature_normalized":"battery","feedback_type":"feature"}""")
    val generalExpected = org.bson.BsonDocument.parse("""{"parent_asin":"DEMO","feedback_type":"general"}""")
    assert(fields(FeedbackRepository.scopeFilter(feature).toBsonDocument()) == fields(featureExpected))
    assert(fields(FeedbackRepository.scopeFilter(general).toBsonDocument()) == fields(generalExpected))
    val sort = FeedbackRepository.evidenceSort.toBsonDocument()
    assert(sort.getInt32("event_timestamp").getValue == -1 && sort.getInt32("feedback_id").getValue == 1)
    assert(sort.keySet().iterator().next() == "event_timestamp")
    assert(FeedbackRepository.DefaultMaxEvidence == 10)

  }

  private def verifyPrivacy(): Unit = {
    val row = doc("original-id", Negative,
      "My name is Jane Doe. Contact jane@example.com, +1 (555) 123-4567, 24 Elm Street. Returned it.")
    val prepared = FeedbackRepository.prepare(row).get
    assert(prepared.feedbackId == "original-id" && prepared.sentiment == Negative)
    assert(prepared.feature.isEmpty && prepared.text.contains("Returned it."))
    Seq("Jane", "@", "123-4567", "Elm", "private-user").foreach(value => assert(!prepared.text.contains(value)))
    val featureRow = doc("feature-id", Negative, "Battery drains overnight") ++
      Document("feedback_type" -> "feature", "feature_normalized" -> "battery")
    val opinion = FeedbackRepository.prepare(featureRow).get
    assert(opinion.feature.contains("battery") && opinion.text == "Battery drains overnight")
    val prompt = mapper.readTree(ReportPromptBuilder.build(
      InitialReport(ProductScope("DEMO"), fixtureStatistics, Vector(opinion, prepared))).last.content)
    val feedback = prompt.path("feedback")
    assert(feedback.get(0).path("scope").asText() == "battery" && feedback.get(0).path("text").asText() == opinion.text)
    assert(feedback.get(1).path("scope").asText() == "general" && feedback.get(1).path("text").asText() == prepared.text)
    val long = FeedbackRepository.prepare(doc("long", Positive, "Good " + "😀" * 500)).get.text
    assert(long.codePointCount(0, long.length) == 320 && !Character.isHighSurrogate(long.last))
    assert(FeedbackRepository.prepare(doc("email-only", Positive, "jane@example.com")).isEmpty)
  }

  private def verifyGeneration(): Unit = {
    val product = ProductScope("DEMO")
    val row = FeedbackEvidence("id", "Battery drains overnight", Negative, Some("battery"))
    val snapshot = ProductSnapshot(ProductStatistics(fixtureStatistics, ReportStatistics(0, 0, 0),
      Vector("battery" -> fixtureStatistics)), Set(row.feedbackId))
    val never = new ReportGenerator((_, _) => throw new AssertionError("Unexpected provider call"), model)
    assert(never.generateProduct(product, snapshot, Vector.empty, None) == Left(EmptyFeedback))
    assert(scala.util.Try(never.generateProduct(product, snapshot, Vector(row, row), None))
      .failed.toOption.exists(_.isInstanceOf[IllegalArgumentException]))
    val longText = row.copy(text = "x" * 6000)
    assert(never.generateProduct(product, snapshot, Vector(longText), None) == Left(RequestBudgetExceeded))
    val oversized = PreviousReportContext("x" * 5000, "", Vector.empty, Vector.empty)
    assert(never.generateProduct(product, snapshot, Vector(row), Some(oversized)) == Left(PreviousContextBudgetExceeded))
    val largerContext = LlmConfig.fromEnvironment(Map("LLM_CONTEXT_SIZE" -> "8192")).contextSize
    val shortEnoughForLargeContext = PreviousReportContext("x" * 2500, "", Vector.empty, Vector.empty)
    val defaultContext = new ReportGenerator((_, _) => throw new AssertionError("Unexpected provider call"), model, 8000)
    assert(defaultContext.generateProduct(product, snapshot, Vector(row), Some(shortEnoughForLargeContext)) ==
      Left(PreviousContextBudgetExceeded))
    val expanded = new ReportGenerator((_, _) => Left(LlmClient.TimedOut), model, 8000, largerContext)
    assert(expanded.generateProduct(product, snapshot, Vector(row), Some(shortEnoughForLargeContext)) ==
      Left(ApiFailure(LlmClient.TimedOut)))
    assert(requestBudget(Map.empty) == 5000 && requestBudget(Map("LLM_MAX_REQUEST_BYTES" -> "9000")) == 9000)
    for (value <- Vector("0", "32769", "invalid"))
      assert(scala.util.Try(requestBudget(Map("LLM_MAX_REQUEST_BYTES" -> value))).isFailure)
    val limited = new ReportGenerator((_, _) => Left(LlmClient.RateLimited(Some(2))), model)
    assert(limited.generateProduct(product, snapshot, Vector(row), None) == Left(ApiFailure(LlmClient.RateLimited(Some(2)))))
    val invalid = new ReportGenerator((_, _) => Right(Completion(mapper.createObjectNode(), None)), model)
    assert(invalid.generateProduct(product, snapshot, Vector(row), None) ==
      Left(InvalidReport("Report must contain exactly the four required fields", 1)))

    val rows = Vector.tabulate(3)(i => row.copy(feedbackId = s"batch-id-$i"))
    val valid = mapper.readTree("""{"positive_summary":"","negative_summary":"","new_issues":[],
      "recommendations":["Check the battery during normal use."]}""").asInstanceOf[ObjectNode]
    var requests = 0
    val laterInvalid = new ReportGenerator((_, _) => {
      requests += 1
      val response = if (requests < 3) valid else valid.deepCopy[ObjectNode]().set[ObjectNode](
        "recommendations", mapper.createArrayNode())
      Right(Completion(response, None))
    }, model)
    assert(laterInvalid.generateProduct(product, snapshot.copy(feedbackIds = rows.map(_.feedbackId).toSet),
      rows, None, batchSize = 1) ==
      Left(InvalidReport("Report requires one or two nonblank recommendations", 3)))
  }

  private def verifyProductBatches(): Unit = {
    val scope = ProductScope("A")
    val stats = ReportStatistics(53, 47, 0)
    val rows = Vector.tabulate(100)(i => FeedbackEvidence(s"id-$i",
      s"Observation $i " + "x" * 225, Positive, Some("display")))
    val snapshot = ProductSnapshot(ProductStatistics(stats, ReportStatistics(0, 0, 0),
      Vector("display" -> stats)), rows.map(_.feedbackId).toSet)
    var calls = 0
    val seen = ArrayBuffer.empty[String]
    val batches = ArrayBuffer.empty[Vector[String]]
    val generator = new ReportGenerator(
      (messages, _) => {
        calls += 1
        val payload = mapper.readTree(messages.last.content)
        val text = payload.path("feedback").elements().asScala.map(_.path("text").asText()).toVector
        assert(text.nonEmpty && text.size <= 10)
        seen ++= text
        assert(payload.path("exact_full_snapshot").path("product").toString == "[53,47,0]")
        if (calls > 1) {
          assert(payload.path("mode").asText() == "incremental")
          assert(payload.path("previous_report").path("positive_summary").asText() == "Clear display.")
          assert(payload.path("previous_report").path("negative_summary").asText() == "The display flickers.")
          assert(payload.path("known_issues").get(0).path("name").asText() == "Screen flicker")
        }
        val json = mapper.readTree("""{"positive_summary":"","negative_summary":"","new_issues":[],
          "recommendations":["Check display behavior during normal use."]}""").asInstanceOf[ObjectNode]
        if (calls == 1) {
          json.put("positive_summary", "Clear display.").put("negative_summary", "The display flickers.")
          json.putArray("new_issues").addObject().put("name", "Screen flicker").put("description", "The display flickers.")
        }
        if (calls == 2) {
          json.put("negative_summary", "No new concrete complaints found in current feedback.")
          val issues = json.putArray("new_issues")
          issues.addObject().put("name", " SCREEN  FLICKER ").put("description", "A repeat.")
          issues.addObject().put("name", "Low brightness").put("description", "The display is dim.")
        }
        Right(LlmClient.Completion(json, None))
      }, LlmConfig.DefaultModel)
    val result = generator.generateProduct(scope, snapshot, rows, None, 10,
      batch => batches += batch.submittedFeedbackIds).toOption.get
    assert(calls > 10 && batches.flatten.toVector == rows.map(_.feedbackId))
    assert(seen.toVector == rows.map(_.text) && result.submittedFeedbackIds == rows.map(_.feedbackId))
    assert(result.output.newIssues == Vector(NewIssue("Screen flicker", "The display flickers."), NewIssue("Low brightness", "The display is dim.")))
    assert(result.output.positiveSummary == "Clear display." && result.output.negativeSummary == "The display flickers.")
    println(s"PASS 100 selected records submitted exactly once across $calls budget-limited requests")
  }
}
