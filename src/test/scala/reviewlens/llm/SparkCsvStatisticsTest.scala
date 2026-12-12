package reviewlens.llm

import java.nio.file.{Files, Path}
import java.time.Instant
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import reviewlens.analytics.FeedbackSnapshot
import reviewlens.llm.LlmModels._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

object SparkCsvStatisticsTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private val feature = FeatureScope("A", "screen, large")
  private val general = GeneralScope("A")
  private val id = "feedback-id"
  private val digest = "a" * 64
  private def await[A](work: Future[A]): A = Await.result(work, 30.seconds)

  def main(args: Array[String]): Unit = {
    val root = Files.createTempDirectory("reviewlens-statistics-")
    try {
      def write(name: String, csv: String): Unit = {
        val directory = Files.createDirectories(root.resolve(name))
        Files.writeString(directory.resolve("_SUCCESS"), "")
        Files.writeString(directory.resolve("part-00000.csv"), csv)
      }
      val featureHeader = "parent_asin,feature_normalized,sentiment,feedback_count\n"
      val generalHeader = "parent_asin,sentiment,feedback_count\n"
      val scans = new java.util.concurrent.atomic.AtomicInteger
      val membershipChecks = new java.util.concurrent.atomic.AtomicInteger
      val laterId = "new-feedback-id"
      def provider(actual: String = digest): Future[ScopedStatisticsProvider] =
        SparkCsvStatistics.load(root, () => { scans.incrementAndGet(); Future.successful(actual) },
          (scope, ids) => {
            membershipChecks.incrementAndGet()
            val allowed = if (scope == feature) Set(id, laterId) else Set(id)
            Future.successful(ids.subsetOf(allowed))
          })
      def get(p: ScopedStatisticsProvider, scope: ReportScope) =
        await(p.verified(scope, Instant.now(), Set(id)))
      def rejected(startup: Future[ScopedStatisticsProvider], reason: String): Unit =
        assert(scala.util.Try(await(startup)).failed.toOption.exists {
          case error: SparkCsvStatistics.StartupFailure => error.getMessage.contains(reason)
          case _ => false
        })

      rejected(provider(), "missing, incomplete, or invalid")
      Files.writeString(root.resolve(FeedbackSnapshot.Manifest), digest)
      write("feature_sentiment_by_product", featureHeader + "A,\"screen, large\",positive,3000000000\n")
      rejected(provider(), "missing, incomplete, or invalid")
      write("general_sentiment_by_product", generalHeader + "A,negative,2\nA,neutral,1\n")
      rejected(provider("b" * 64), "stale")
      scans.set(0)
      val started = System.nanoTime()
      val valid = await(provider())
      val startupMillis = (System.nanoTime() - started) / 1e6
      val featureCounts = ReportStatistics(3000000000L, 0, 0)
      val generalCounts = ReportStatistics(0, 2, 1)
      assert(get(valid, feature).contains(featureCounts))
      assert(get(valid, general).contains(generalCounts))
      assert(get(valid, GeneralScope("unknown")).isEmpty)
      assert(await(valid.verified(feature, Instant.now(), Set("missing-id"))).isEmpty)
      assert(await(valid.verified(general, Instant.now(), Set(laterId))).isEmpty)
      assert(await(valid.verified(feature, Instant.now(), Set.empty)).isEmpty)

      val mapper = new ObjectMapper
      val evidence = FeedbackEvidence(id, Opinion("Clear screen"), Positive)
      val later = evidence.copy(feedbackId = laterId)
      val generator = new ReportGenerator(_ => Future.successful(Vector(evidence)),
        (_, ids) => Future.successful(Vector(evidence, later).filter(row => ids(row.feedbackId))), (messages, _, _, _) => {
          assert(mapper.readTree(messages.last.content).path("statistics").path("positive_count").asLong() == 3000000000L)
          val response = mapper.readTree("""{"positive_summary":"Clear screen.","negative_summary":"",
            "existing_issues":[],"new_issues":[],"recommendations":[]}""").asInstanceOf[ObjectNode]
          Right(LlmClient.Completion(response, None))
        }, LlmConfig.DefaultModel)
      val first = await(generator.generateSelected(feature, Set(id), get(valid, feature).get)).toOption.get
      val previous = PreviousReportContext(first.output.positiveSummary, first.output.negativeSummary, Vector.empty, Vector.empty)
      // An invalid replacement CSV cannot affect an already verified provider.
      write("feature_sentiment_by_product", "invalid")
      val cumulative = await(valid.verified(feature, Instant.now(), Set(later.feedbackId))).get
      val next = await(generator.generateIncremental(feature, Set(later.feedbackId), cumulative, previous)).toOption.get
      assert(first.submittedFeedbackIds == Vector(id) && next.submittedFeedbackIds == Vector(later.feedbackId))

      assert(scans.get() == 1 && membershipChecks.get() == 6)
      println(f"Isolated fixture startup $startupMillis%.3f ms, fingerprint invocations=${scans.get()}, mocked reports=2")

      write("feature_sentiment_by_product", featureHeader + "A,\"screen, large\",positive,3000000000\n")
      for (bad <- Vector("A,positive,-1\n", "A,positive,1.5\n", "A,positive,9223372036854775808\n",
        "A,mixed,1\n", "A,positive,1\nA,positive,2\n", "A,positive\n")) {
        write("general_sentiment_by_product", generalHeader + bad)
        rejected(provider(), "missing, incomplete, or invalid")
      }
      println("PASS Spark CSV scope, Long counts, zero fill, freshness, malformed data and mocked report integration")
    } finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete))
  }
}
