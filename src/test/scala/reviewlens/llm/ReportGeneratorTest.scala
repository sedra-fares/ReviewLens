package reviewlens.llm

import java.nio.charset.StandardCharsets.UTF_8
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.mongodb.scala.bson.Document
import reviewlens.llm.LlmClient.{Completion, Message, TokenUsage}
import reviewlens.llm.LlmModels._
import reviewlens.llm.ReportGenerator._
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

object ReportGeneratorTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private val mapper = new ObjectMapper()
  private val feature = FeatureScope("DEMO", "battery")
  private val general = GeneralScope("DEMO")
  private val fixtureStatistics = ReportStatistics(40, 17, 0)
  private val model = LlmConfig.DefaultModel

  private def await[A](run: Future[A]): A = Await.result(run, 10.seconds)
  private def doc(id: String, sentiment: Sentiment, text: String): Document =
    Document("feedback_id" -> id, "sentiment" -> sentiment.label, "excerpt" -> text, "user_id" -> "private-user")

  def main(args: Array[String]): Unit = {
    verifySelection()
    verifyPrivacy()
    verifyGeneration()
    println("PASS feedback scope, ordering, limits, redaction, generation, and typed failure regressions")
  }

  private def verifySelection(): Unit = {
    def fields(query: org.bson.BsonDocument): Map[String, org.bson.BsonValue] = {
      import scala.jdk.CollectionConverters._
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

    // Already in database sort order, including two records from the same time ordered by ID.
    val source = Vector(
      Positive -> doc("p1", Positive, "lasts all day"),
      Positive -> doc("p2", Positive, "runs all day"),
      Negative -> doc("n1", Negative, "drains overnight"),
      Positive -> doc("p3", Positive, "good runtime"),
      Neutral -> doc("u1", Neutral, "has a battery"))
    val calls = ArrayBuffer.empty[Int]
    def fetch(sentiments: Vector[Sentiment], excluded: Vector[String], limit: Int): Future[Vector[Document]] = {
      calls.synchronized { calls += limit }
      Future.successful(source.collect { case (s, row)
        if sentiments.contains(s) && !excluded.contains(row.getString("feedback_id")) => row }.take(limit))
    }
    val chosen = await(FeedbackRepository.select(4, fetch)).map(_.getString("feedback_id"))
    assert(chosen == Vector("p1", "n1", "p2", "p3") && calls.toVector == Vector(2, 2, 1))
    calls.clear()
    assert(await(FeedbackRepository.select(1, fetch)).map(_.getString("feedback_id")) == Vector("p1"))
    assert(calls.toVector == Vector(1))
  }

  private def verifyPrivacy(): Unit = {
    val row = doc("original-id", Negative,
      "My name is Jane Doe. Contact jane@example.com, +1 (555) 123-4567, 24 Elm Street. Returned it.")
    val prepared = FeedbackRepository.prepare(general, row).get
    assert(prepared.feedbackId == "original-id" && prepared.sentiment == Negative)
    assert(prepared.text.isInstanceOf[SourceExcerpt] && prepared.text.value.contains("Returned it."))
    Seq("Jane", "@", "123-4567", "Elm", "private-user").foreach(value => assert(!prepared.text.value.contains(value)))
    assert(FeedbackRepository.prepare(feature, row).get.text.isInstanceOf[Opinion])
    val long = FeedbackRepository.prepare(general, doc("long", Positive, "Good " + "😀" * 500)).get.text.value
    assert(long.codePointCount(0, long.length) == 320 && !Character.isHighSurrogate(long.last))
    assert(FeedbackRepository.prepare(general, doc("email-only", Positive, "jane@example.com")).isEmpty)
  }

  // Keep the original full-scope retrieval covered after adding incremental reads.
  private def initialGenerator(fetch: ReportScope => Future[Vector[FeedbackEvidence]],
                               complete: (Seq[Message], String, ObjectNode, Int) => Either[LlmClient.Error, Completion],
                               model: String): ReportGenerator =
    new ReportGenerator(fetch, (_, _) => throw new AssertionError("Initial report must use the full scope"),
      complete, model)

  private def verifyGeneration(): Unit = {
    val positive = FeedbackEvidence("p1", Opinion("lasts all day"), Positive)
    val negative = FeedbackEvidence("n1", Opinion("drains overnight"), Negative)
    val additional = (1 to 100).map(n => FeedbackEvidence(s"extra-$n", Opinion("ÿ" * 320), Positive))
    val evidence = Vector(positive, negative) ++ additional
    val json = mapper.readTree(
      """{"positive_summary":"Customers praised all-day battery life.",
        |"negative_summary":"A customer reported overnight battery drain.",
        |"existing_issues":[],
        |"new_issues":[{"name":"Overnight drain","description":"The battery drains while idle.","evidence_ids":["F2"]}],
        |"recommendations":["Check standby power use."]}""".stripMargin).asInstanceOf[ObjectNode]
    val usage = TokenUsage(Some(100), Some(40), Some(140))
    val generator = initialGenerator(
      scope => { assert(scope == feature); Future.successful(evidence) },
      (messages, name, schema, max) => {
        val body = LlmClient.requestBody(model, messages, name, schema, max)
        assert(body.getBytes(UTF_8).length <= MaxRequestBytes && max == 2048)
        val input = mapper.readTree(messages.last.content)
        assert(input.path("statistics").path("positive_count").asInt() == 40)
        assert(input.path("evidence").path(0).path("feedback_id").asText() == "F1")
        assert(input.path("evidence").path(1).path("feedback_id").asText() == "F2")
        assert(input.path("evidence").size() < evidence.size)
        Right(Completion(json, Some(usage)))
      }, model)
    assert(requestBudget(Map.empty) == 5000)
    assert(requestBudget(Map("LLM_MAX_REQUEST_BYTES" -> "9000")) == 9000)
    for (invalidBudget <- Vector("0", "32769", "invalid"))
      assert(scala.util.Try(requestBudget(Map("LLM_MAX_REQUEST_BYTES" -> invalidBudget))).isFailure)
    val larger = new ReportGenerator(_ => Future.successful(Vector(positive, negative)),
      (_, _) => Future.successful(Vector.empty), (_, _, schema, _) => {
        assert(schema.path("properties").path("new_issues").path("items").path("properties")
          .path("evidence_ids").path("minItems").asInt() == 1)
        Right(Completion(json, None))
      }, model, 10000)
    assert(await(larger.generate(GeneralScope("x" * 6000), fixtureStatistics)).isRight)
    val result = await(generator.generate(feature, fixtureStatistics)).toOption.get
    assert(result.output.newIssues.head.evidenceIds == Vector("n1") && result.usage.contains(usage))
    assert(result.input.statistics == fixtureStatistics && result.input.evidence.size < evidence.size)

    def noApi = initialGenerator(_ => Future.successful(Vector(positive)),
      (_, _, _, _) => throw new AssertionError("LLM must not be called"), model)
    val empty = initialGenerator(_ => Future.successful(Vector.empty),
      (_, _, _, _) => throw new AssertionError("LLM must not be called"), model)
    assert(await(empty.generate(general, fixtureStatistics)) == Left(EmptyFeedback))
    assert(await(noApi.generate(GeneralScope("x" * 6000), fixtureStatistics)) == Left(RequestBudgetExceeded))
    val unavailable = initialGenerator(_ => Future.failed(new IllegalStateException("private")),
      (_, _, _, _) => throw new AssertionError("LLM must not be called"), model)
    assert(await(unavailable.generate(feature, fixtureStatistics)) == Left(FeedbackUnavailable))
    val limited = initialGenerator(_ => Future.successful(evidence),
      (_, _, _, _) => Left(LlmClient.RateLimited(Some(2))), model)
    assert(await(limited.generate(feature, fixtureStatistics)) == Left(ApiFailure(LlmClient.RateLimited(Some(2)))))
    val invalid = initialGenerator(_ => Future.successful(Vector(positive)),
      (_, _, _, _) => Right(Completion(json, None)), model)
    assert(await(invalid.generate(feature, fixtureStatistics)).left.toOption.exists {
      case InvalidReport(reason) => reason.contains("unknown feedback ID")
      case _ => false
    })
  }
}
