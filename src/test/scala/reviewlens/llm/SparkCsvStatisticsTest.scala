package reviewlens.llm

import java.nio.file.{Files, Path}
import reviewlens.analytics.FeedbackSnapshot
import reviewlens.llm.LlmModels._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

object SparkCsvStatisticsTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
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
      val ids = Set("f1", "f2", "g1", "g2", "g3")
      def provider(actual: String = digest, membership: Set[String] = ids): Future[Map[String, ProductSnapshot]] =
        SparkCsvStatistics.load(root, () => { scans.incrementAndGet(); Future.successful(actual) }, () => Map("A" -> membership))
      def rejected(startup: Future[Map[String, ProductSnapshot]], reason: String): Unit =
        assert(scala.util.Try(await(startup)).failed.toOption.exists {
          case error: SparkCsvStatistics.StartupFailure => error.getMessage.contains(reason)
          case _ => false
        })

      rejected(provider(), "missing, incomplete, or invalid")
      Files.writeString(root.resolve(FeedbackSnapshot.Manifest), digest)
      write("feature_sentiment_by_product", featureHeader + "A,\"screen, large\",positive,2\n")
      rejected(provider(), "missing, incomplete, or invalid")
      write("general_sentiment_by_product", generalHeader + "A,negative,2\nA,neutral,1\n")
      rejected(provider("b" * 64), "stale")
      rejected(provider(membership = Set.empty), "membership differ")
      scans.set(0)
      val valid = await(provider())
      val product = valid("A")
      assert(product.statistics.total == ReportStatistics(2, 2, 1))
      assert(product.statistics.general == ReportStatistics(0, 2, 1))
      assert(product.statistics.features == Vector("screen, large" -> ReportStatistics(2, 0, 0)))
      assert(product.feedbackIds == ids && !valid.contains("unknown"))
      write("feature_sentiment_by_product", "invalid")
      assert(valid("A") == product && scans.get() == 1)
      write("feature_sentiment_by_product", featureHeader + "A,\"screen, large\",positive,2\n")
      for (bad <- Vector("A,positive,-1\n", "A,positive,1.5\n", "A,positive,9223372036854775808\n",
        "A,mixed,1\n", "A,positive,1\nA,positive,2\n", "A,positive\n")) {
        write("general_sentiment_by_product", generalHeader + bad)
        rejected(provider(), "missing, incomplete, or invalid")
      }
      println("PASS Spark CSV product totals, zero fill, membership, freshness and malformed data")
    } finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete))
  }
}
