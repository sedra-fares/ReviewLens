package reviewlens.llm

import java.time.Clock
import java.util.UUID
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.mongodb.scala._
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{IndexOptions, Indexes}
import reviewlens.analytics.FeedbackSnapshot
import reviewlens.llm.LlmModels._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.Using

object LlmReportJobAtlasTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private def await[A](work: Future[A]): A = Await.result(work, 90.seconds)

  def main(args: Array[String]): Unit = Using.resource(MongoClient(sys.env("MONGODB_URI"))) { client =>
    val suffix = UUID.randomUUID().toString
    val env = Map("MONGODB_DATABASE" -> s"test_reporting_db_$suffix", "MONGODB_FEEDBACK_COLLECTION" -> "feedback")
    assert(FeedbackSnapshot.database(Map.empty) == "reviewlens")
    assert(scala.util.Try(FeedbackSnapshot.database(Map("MONGODB_DATABASE" -> " "))).isFailure)
    val db = client.getDatabase(FeedbackSnapshot.database(env))
    val data = db.getCollection("feedback")
    val reports = db.getCollection("feature_reports")
    val issues = db.getCollection("issues")
    val repository = ReportRepository(client, env)
    val feedback = FeedbackRepository.fromEnvironment(client, env.updated("LLM_MAX_EVIDENCE_RECORDS", "4"))
    val mapper = new ObjectMapper
    val count = ReportStatistics(2, 1, 1)
    val original = Set("p1", "p2", "n1", "g1")
    val saved = ProductSnapshot(ProductStatistics(count, ReportStatistics(0, 0, 1),
      Vector("display" -> ReportStatistics(2, 1, 0))), original)
    val other = ProductSnapshot(ProductStatistics(ReportStatistics(1, 0, 0), ReportStatistics(1, 0, 0), Vector.empty),
      Set("other"))
    var snapshots = Map("A" -> saved, "B" -> other)
    var calls = 0
    val generator = new ReportGenerator((messages, _) => {
      calls += 1
      val input = mapper.readTree(messages.last.content)
      assert(input.path("scope").asText() == "overall product")
      if (calls == 1) {
        assert(input.path("exact_full_snapshot").path("product").get(0).asInt() == 2)
        assert(input.path("feedback").toString.contains("display") && input.path("feedback").toString.contains("general"))
      } else {
        assert(input.path("mode").asText() == "incremental")
        assert(input.path("exact_full_snapshot").path("product").get(1).asInt() == 2)
        assert(input.path("feedback").size() == 1 && input.path("feedback").get(0).path("text").asText() == "Screen flickers")
      }
      val output = mapper.readTree("""{"positive_summary":"Bright screen.","negative_summary":"Screen complaints.",
        "new_issues":[],"recommendations":["Check display behavior under normal use."]}""").asInstanceOf[ObjectNode]
      Right(LlmClient.Completion(output, None))
    }, LlmConfig.DefaultModel)
    def row(id: String, label: String, text: String, general: Boolean = false, product: String = "A"): Document = {
      val common = Document("feedback_id" -> id, "parent_asin" -> product, "sentiment" -> label)
      if (general) common ++ Document("feedback_type" -> "general", "source_text" -> text)
      else common ++ Document("feedback_type" -> "feature", "feature_normalized" -> "display", "opinion" -> text)
    }
    try {
      await(repository.initialize())
      await(data.insertMany(Vector(row("p1","positive","Bright screen"), row("p2","positive","Readable screen"),
        row("n1","negative","Dim at an angle"), row("g1","neutral","Works as described", general = true),
        row("other","positive","Separate product", general = true, product = "B"))).toFuture())
      val scope = ProductScope("A")
      val sample = await(feedback.productSample(scope, saved, original + "other"))
      assert(sample == await(feedback.productSample(scope, saved, original + "other")))
      assert(sample.map(_.feedbackId).toSet == original)
      assert(sample.exists(_.feature.isEmpty) && sample.exists(_.feature.contains("display")))
      assert(sample.map(_.sentiment).toSet == Set(Positive, Negative, Neutral))

      // Use three evidence slots to leave one historical record unsampled.
      val bounded = new FeedbackRepository(data, 3)
      def start(minimum: Int) =
        new LlmReportJob(bounded, repository, generator, snapshots, LlmReportJob.Settings(60, minimum, sampleSize = 3), Clock.systemUTC())
      val firstJob = start(2)
      assert(firstJob.runOnce() == LlmReportJob.PassSummary(1, 0, 1, 0, 0, 0))
      val initial = await(repository.latestReport(scope)).get
      assert(initial.version == 1 && initial.statistics == count && initial.analyzedFeedbackIds == original)
      assert(initial.submittedFeedbackIds.size == 3 && !initial.submittedFeedbackIds.contains("other"))
      assert(firstJob.runOnce() == LlmReportJob.PassSummary(0, 1, 1, 0, 0, 0))
      assert(!start(2).runOnce().incomplete)
      assert(calls == 1 && await(repository.latestReport(ProductScope("B"))).isEmpty)

      await(data.insertOne(row("late", "negative", "Screen flickers")).toFuture())
      val updated = saved.copy(statistics = saved.statistics.copy(total = count.copy(negativeCount = 2),
        features = Vector("display" -> ReportStatistics(2,2,0))), feedbackIds = original + "late")
      snapshots = Map("A" -> updated, "B" -> other)
      // Use only the updated product snapshot for this pass. Product B was already checked independently.
      snapshots -= "B"
      val incremental = start(1)
      assert(incremental.runOnce().committed == 1)
      assert(incremental.runOnce().alreadyProcessed == 1)
      val latest = await(repository.latestReport(scope)).get
      assert(calls == 2 && latest.version == 2 && latest.submittedFeedbackIds == Vector("late"))
      assert(latest.analyzedFeedbackIds == updated.feedbackIds && latest.statistics.negativeCount == 2)
      assert(await(repository.processedFeedbackIds(scope)) == initial.submittedFeedbackIds.toSet + "late")
      for (n <- Vector(99, 100, 101)) {
        val key = s"size-$n"
        val ids = (1 to n).map(i => s"$key-$i").toVector
        val fixtures = ids.zipWithIndex.map { case (id, index) =>
          row(id, if (index % 2 == 0) "positive" else "negative", s"Observation $index",
            general = index % 4 < 2, product = key)
        }
        // Redacted-only records sort ahead of most usable records and exercise paging.
        val unusable = (1 to 4).map(i => row(s"$key-0-$i", "positive", "test@example.com", product = key))
        await(data.insertMany(fixtures ++ unusable).toFuture())
        val sized = saved.copy(feedbackIds = ids.toSet ++ (1 to 4).map(i => s"$key-0-$i"))
        val selected = await(feedback.productSample(ProductScope(key), sized, sized.feedbackIds, 100))
        assert(selected == await(feedback.productSample(ProductScope(key), sized, sized.feedbackIds, 100)))
        assert(selected.size == math.min(n, 100) && selected.map(_.feedbackId).distinct.size == selected.size)
        assert(selected.exists(_.feature.isEmpty) && selected.exists(_.feature.nonEmpty))
        assert(selected.map(_.sentiment).toSet == Set(Positive, Negative))
      }

      val failScope = ProductScope("F")
      val failIds = Set("f1", "f2", "f3")
      await(data.insertMany(failIds.toVector.map(id => row(id, "positive", s"Feedback $id", product = "F"))).toFuture())
      snapshots = Map("F" -> saved.copy(feedbackIds = failIds))
      var attempts = 0
      val failMiddle = new ReportGenerator((_, _) => {
        attempts += 1
        if (attempts == 2) Left(LlmClient.TimedOut)
        else Right(LlmClient.Completion(mapper.readTree("""{"positive_summary":"Works.","negative_summary":"",
          "new_issues":[],"recommendations":["Maintain the current product quality."]}""").asInstanceOf[ObjectNode], None))
      }, LlmConfig.DefaultModel)
      val failed = new LlmReportJob(new FeedbackRepository(data, 1), repository, failMiddle, snapshots,
        LlmReportJob.Settings(60, 1), Clock.systemUTC())
      assert(failed.runOnce() == LlmReportJob.PassSummary(0, 0, 0, 1, 0, 0))
      val deferred = failed.runOnce()
      assert(deferred.failedOrDeferred == 1 && deferred.incomplete && deferred.toString.contains("status=incomplete"))
      assert(attempts == 2 && await(repository.latestReport(failScope)).isEmpty &&
        await(repository.processedFeedbackIds(failScope)).isEmpty)
      await(reports.createIndex(Indexes.ascending("positive_summary"), IndexOptions().unique(true)
        .partialFilterExpression(Document("positive_summary" -> "Persistence conflict."))).toFuture())
      await(reports.insertOne(Document("positive_summary" -> "Persistence conflict.")).toFuture())
      val writeFails = new ReportGenerator((_, _) => {
        val output = mapper.readTree("""{"positive_summary":"Persistence conflict.","negative_summary":"",
          "new_issues":[],"recommendations":["Maintain the current product quality."]}""").asInstanceOf[ObjectNode]
        Right(LlmClient.Completion(output, None))
      }, LlmConfig.DefaultModel)
      val pending = new LlmReportJob(feedback, repository, writeFails, snapshots,
        LlmReportJob.Settings(60, 1), Clock.systemUTC()).runOnce()
      assert(pending == LlmReportJob.PassSummary(0, 0, 0, 0, 1, 0) && pending.incomplete)
      println("PASS alternate database configuration, product processing and complete/incomplete pass summaries")
    } finally {
      try await(data.drop().toFuture()) finally try await(reports.drop().toFuture()) finally await(issues.drop().toFuture())
    }
  }
}
