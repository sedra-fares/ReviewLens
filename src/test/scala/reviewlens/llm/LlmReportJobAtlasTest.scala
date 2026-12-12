package reviewlens.llm

import java.time.{Clock, Instant, ZoneId, ZoneOffset}
import java.util.UUID
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.mongodb.scala.MongoClient
import org.mongodb.scala.bson.{BsonDateTime, Document}
import org.mongodb.scala.model.{IndexOptions, Indexes}
import reviewlens.llm.LlmModels._
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.{Try, Using}

object LlmReportJobAtlasTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private def await[A](f: Future[A]): A = Await.result(f, 60.seconds)
  private class TestClock extends Clock {
    private var now = Instant.EPOCH
    override def getZone: ZoneId = ZoneOffset.UTC
    override def withZone(zone: ZoneId): Clock = Clock.fixed(now, zone)
    override def instant(): Instant = now
    def advance(seconds: Int): Unit = now = now.plusSeconds(seconds)
  }
  private val defaults = LlmReportJob.settings(Map.empty)

  def main(args: Array[String]): Unit = {
    assert(defaults == LlmReportJob.Settings(60, 2, 2, 24))
    assert(Try(LlmReportJob.settings(Map("LLM_MIN_NEW_FEEDBACK" -> "0"))).isFailure)
    verifyLimits()
    Using.resource(MongoClient(sys.env("MONGODB_URI")))(verifyJob)
    println("PASS job discovery, threshold, fairness, retries, limits, initial/incremental commits and manual execution")
  }

  private def verifyLimits(): Unit = {
    val clock = new TestClock
    val gate = new LlmReportJob.RequestLimits(defaults.copy(perDay = 3), clock)
    def attempt(error: LlmClient.Error): Unit = assert(gate.call(Left(error)) == Left(error))
    attempt(LlmClient.RateLimited(Some(90)))
    clock.advance(60)
    assert(!gate.available)
    clock.advance(30)
    attempt(LlmClient.ServerError(503))
    attempt(LlmClient.TimedOut)
    assert(!gate.available)
    clock.advance(60)
    assert(!gate.available) // Three attempts, including retries, still occupy the rolling day.
    clock.advance(86400 - 150)
    assert(gate.available)
    val minute = new LlmReportJob.RequestLimits(defaults, clock)
    (1 to 2).foreach(_ => minute.call(Left(LlmClient.TransportError)))
    assert(!minute.available)
    clock.advance(60)
    assert(minute.available)
  }

  private def verifyJob(client: MongoClient): Unit = {
    val clock = new TestClock
    val suffix = UUID.randomUUID().toString
    val db = client.getDatabase("reviewlens")
    val data = db.getCollection(s"test_job_feedback_$suffix")
    val reportData = db.getCollection(s"test_job_reports_$suffix")
    val issueData = db.getCollection(s"test_job_issues_$suffix")
    val feedback = new FeedbackRepository(data, 10)
    val reports = new ReportRepository(client, reportData.namespace.getCollectionName, issueData.namespace.getCollectionName)
    val gate = new LlmReportJob.RequestLimits(defaults, clock)
    val mapper = new ObjectMapper
    val calls = ArrayBuffer.empty[(String, String)]
    var statsAvailable = false
    var failFirst = true
    val stats: ScopedStatisticsProvider = (scope, cutoff, ids) => {
      assert(cutoff == clock.instant() && ids.nonEmpty)
      // Exact synthetic counts include even the row whose excerpt is removed during preparation.
      val positive = scope match {
        case GeneralScope("A") => 2
        case FeatureScope("A", "battery") => if (ids.exists(_.startsWith("late"))) 4 else 2
        case GeneralScope("B") => 2
        case GeneralScope("Z") => 10
        case _ => throw new AssertionError("Unexpected scope")
      }
      Future.successful(Option.when(statsAvailable)(ReportStatistics(positive, 0, 0)))
    }
    val generator = new ReportGenerator(_ => throw new AssertionError("Unrestricted evidence read"),
      feedback.fetchUnprocessed, (messages, _, _, _) => gate.call {
        val input = mapper.readTree(messages.last.content)
        val product = input.path("scope").path("parent_asin").asText()
        calls += product -> input.path("mode").asText()
        if (failFirst) { failFirst = false; Left(LlmClient.ServerError(503)) }
        else {
          val output = mapper.readTree("""{"positive_summary":"Works.","negative_summary":"",
            "existing_issues":[],"new_issues":[],"recommendations":[]}""").asInstanceOf[ObjectNode]
          Right(LlmClient.Completion(output, None))
        }
      }, LlmConfig.DefaultModel)
    val job = new LlmReportJob(feedback, reports, generator, stats, defaults, gate, clock)
    val battery = FeatureScope("A", "battery")
    def row(scope: ReportScope, id: String, body: String = "works", time: Long = 1000): Document = {
      val fields = Document("parent_asin" -> scope.parentAsin, "feedback_id" -> id,
        "sentiment" -> "positive", "event_timestamp" -> BsonDateTime(time))
      scope match {
        case FeatureScope(_, feature) => fields ++ Document("feedback_type" -> "feature", "feature_normalized" -> feature, "opinion" -> body)
        case _: GeneralScope => fields ++ Document("feedback_type" -> "general", "source_text" -> body)
      }
    }
    def insert(rows: Document*): Unit = { await(data.insertMany(rows).toFuture()); () }
    def processed(scope: ReportScope): Set[String] = await(reports.processedFeedbackIds(scope))
    def pass(small: Boolean = false): Unit = { clock.advance(60); job.runOnce(small) }

    try {
      await(reports.initialize())
      val general = GeneralScope("A")
      val singleton = GeneralScope("B")
      val hot = GeneralScope("Z")
      insert(row(general, "g1"), row(general, "g2"), row(battery, "b1"), row(battery, "b2"),
        row(singleton, "unusable", "contact@example.com"), row(singleton, "only"))
      insert((1 to 10).map(i => row(hot, s"long-$i", "界" * 320)): _*)
      job.runOnce(includeSmall = true)
      assert(calls.isEmpty) // Both manual and periodic execution require verified statistics.
      statsAvailable = true
      job.runOnce()
      assert(calls.size == 2 && processed(general).isEmpty && processed(battery) == Set("b1", "b2"))
      job.runOnce(includeSmall = true)
      assert(calls.size == 2) // Manual mode cannot bypass this minute's allowance.
      pass()
      assert(processed(singleton).isEmpty && processed(hot).nonEmpty && processed(hot).size < 10)
      assert(await(feedback.pendingIds(hot, reports, 10)).size == 10 - processed(hot).size)
      pass()
      assert(processed(general) == Set("g1", "g2") && calls.count(_ == ("A" -> "initial")) == 3)

      // A test-only unique index forces the next version to roll back after generation.
      await(reportData.createIndex(Indexes.ascending("parent_asin", "feature_normalized", "positive_summary"),
        IndexOptions().unique(true).partialFilterExpression(Document("feature_normalized" -> "battery")).name("test_reject_repeat_summary")).toFuture())
      insert(row(battery, "late-1", time = 1), row(battery, "late-2", time = 2))
      val attempts = calls.count(_ == ("A" -> "incremental"))
      (1 to 3).iterator.takeWhile(_ => calls.count(_ == ("A" -> "incremental")) == attempts).foreach(_ => pass())
      assert(calls.count(_ == ("A" -> "incremental")) == attempts + 1 && processed(battery).size == 2)
      await(reportData.dropIndex("test_reject_repeat_summary").toFuture())
      pass(small = true)
      assert(processed(battery) == Set("b1", "b2", "late-1", "late-2"))
      assert(calls.count(_ == ("A" -> "incremental")) == attempts + 1)
      assert(await(reports.latestReport(battery)).exists(_.version == 2))
      (1 to 12).iterator.takeWhile(_ => processed(singleton).isEmpty || processed(hot).size < 10).foreach(_ => pass(small = true))
      assert(processed(singleton) == Set("only") && processed(hot).size == 10)
      val before = calls.size
      pass(small = true)
      pass()
      assert(calls.size == before)

      // One good ID on each side of four pages of unusable rows must eventually meet the threshold.
      val sparse = GeneralScope("P")
      insert(row(sparse, "a"), row(sparse, "z"))
      insert((1 to 130).map(i => row(sparse, f"m$i%03d", "private@example.com")): _*)
      assert(await(feedback.pendingIds(sparse, reports, 2)) == Set("a"))
      assert(await(feedback.pendingIds(sparse, reports, 2)) == Set("a", "z"))

      val cooldown = new LlmReportJob.RequestLimits(defaults, clock)
      var attempts429 = 0
      val limited = new ReportGenerator(feedback.fetch, feedback.fetchUnprocessed, (_, _, _, _) => cooldown.call {
        attempts429 += 1
        Left(LlmClient.RateLimited(Some(90)))
      }, LlmConfig.DefaultModel)
      val scopedFixture: ScopedStatisticsProvider = (scope, _, _) =>
        Future.successful(Option.when(scope == sparse)(ReportStatistics(132, 0, 0)))
      val limitedJob = new LlmReportJob(feedback, reports, limited, scopedFixture, defaults, cooldown, clock)
      limitedJob.runOnce(includeSmall = true)
      assert(attempts429 == 1 && processed(sparse).isEmpty)
      clock.advance(60)
      limitedJob.runOnce(includeSmall = true)
      assert(attempts429 == 1)
      clock.advance(30)
      // Resume through the end of the scope sweep, then return to the deferred scope.
      (1 to 3).iterator.takeWhile(_ => attempts429 < 2).foreach(_ => limitedJob.runOnce(includeSmall = true))
      assert(attempts429 == 2 && processed(sparse).isEmpty)
    } finally {
      try await(data.drop().toFuture())
      finally try await(reportData.drop().toFuture()) finally await(issueData.drop().toFuture())
    }
  }
}
