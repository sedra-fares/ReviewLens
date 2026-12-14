package reviewlens.llm

import java.nio.file.{Files, Path}
import reviewlens.analytics.FeedbackSnapshot
import reviewlens.llm.LlmModels.ProductSnapshot
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Offline compatibility reader for the historical CSV fixtures. */
private[llm] object SparkCsvStatistics {
  type StartupFailure = SparkGridFSStatistics.StartupFailure

  def load(root: Path, fingerprint: () => Future[String],
           membership: () => Map[String, Set[String]])(implicit ec: ExecutionContext): Future[Map[String, ProductSnapshot]] =
    SparkGridFSStatistics.load(() => {
      val path = root.resolve(FeedbackSnapshot.Manifest)
      val expected = Files.readString(path).trim
      require(expected.matches("[0-9a-f]{64}"), "Invalid Spark export fingerprint")
      val aggregates = new SparkGridFSStatistics.Aggregates
      SparkGridFSStatistics.Aggregates.Headers.keys.foreach { group =>
        val directory = root.resolve(group)
        require(Files.isRegularFile(directory.resolve("_SUCCESS")), "Incomplete Spark CSV output")
        val parts = Using.resource(Files.list(directory))(_.iterator().asScala.filter { file =>
          val name = file.getFileName.toString
          name.startsWith("part-") && name.endsWith(".csv")
        }.toVector.sorted)
        require(parts.nonEmpty, "Missing Spark CSV parts")
        parts.foreach(path => Using.resource(Files.newBufferedReader(path))(aggregates.add(group, _)))
      }
      require(Files.readString(path).trim == expected, "Spark export changed during load")
      expected -> aggregates.result
    }, fingerprint, membership)
}
