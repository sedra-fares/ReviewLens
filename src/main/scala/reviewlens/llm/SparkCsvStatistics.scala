package reviewlens.llm

import java.nio.file.{Files, Path}
import com.univocity.parsers.csv.{CsvParser, CsvParserSettings, UnescapedQuoteHandling}
import org.mongodb.scala._
import org.mongodb.scala.bson.BsonString
import reviewlens.analytics.FeedbackSnapshot
import reviewlens.llm.LlmModels._
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters._
import scala.util.Using
import scala.util.control.NonFatal

private[llm] object SparkCsvStatistics {
  final class StartupFailure(message: String) extends IllegalStateException(message)

  def fromEnvironment(client: MongoClient, env: Map[String, String])(implicit ec: ExecutionContext): Future[Map[String, ProductSnapshot]] = {
    val membership = mutable.Map.empty[String, mutable.Set[String]]
    def observe(row: org.mongodb.scala.bson.Document): Unit = {
      def value(field: String): Option[String] =
        row.get[BsonString](field).map(_.getValue).filterNot(_.isBlank)
      val kind = value("feedback_type")
      if (kind.contains("general") || (kind.contains("feature") && value("feature_normalized").nonEmpty)) {
        for (product <- value("parent_asin"); id <- value("feedback_id")) {
          require(value("sentiment").exists(Set("positive", "negative", "neutral")),
            "Feedback sentiment must use a canonical label")
          val ids = membership.getOrElseUpdate(product, mutable.Set.empty)
          require(id.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 64 && ids.size < 100000 && ids.add(id), "Invalid or oversized product snapshot membership")
        }
      }
    }
    load(Path.of(env.getOrElse("SPARKSQL_OUTPUT_PATH", FeedbackSnapshot.DefaultOutput)),
      () => FeedbackSnapshot.fingerprint(client, env, observe),
      () => membership.iterator.map { case (product, ids) => product -> ids.toSet }.toMap)
  }

  def load(root: Path, fingerprint: () => Future[String],
           membership: () => Map[String, Set[String]])(implicit ec: ExecutionContext): Future[Map[String, ProductSnapshot]] =
    Future(blocking(read(root))).recoverWith {
      case NonFatal(_) => Future.failed(new StartupFailure("Spark CSV export is missing, incomplete, or invalid. Rerun Spark SQL."))
    }.flatMap { case (expected, counts) =>
      Future.unit.flatMap(_ => fingerprint()).recoverWith {
        case NonFatal(_) => Future.failed(new StartupFailure("Could not verify the Spark export against MongoDB."))
      }.map { actual =>
        if (actual != expected) throw new StartupFailure("Spark CSV export is stale. Rerun Spark SQL before reporting.")
        // The historical workflow keeps writers stopped. Reuse these immutable counts for this job.
        val idsByProduct = membership()
        val productSnapshots = counts.toVector.groupBy(_._1.parentAsin).map { case (product, scopes) =>
          val zero = ReportStatistics(0, 0, 0)
          val total = scopes.map(_._2).foldLeft(zero)(_ + _)
          val general = counts.getOrElse(GeneralScope(product), zero)
          val features = scopes.collect { case (FeatureScope(_, feature), stats) => feature -> stats }
          val ids = idsByProduct.getOrElse(product, Set.empty[String])
          product -> ProductSnapshot(ProductStatistics(total, general, features), ids)
        }
        if (idsByProduct.keySet != productSnapshots.keySet ||
            productSnapshots.values.exists(s => s.statistics.total.total != s.feedbackIds.size))
          throw new StartupFailure("Spark totals and feedback snapshot membership differ. Rerun Spark SQL.")
        productSnapshots
      }
    }

  private def read(root: Path): (String, Map[ReportScope, ReportStatistics]) = {
    val path = root.resolve(FeedbackSnapshot.Manifest)
    val fingerprint = Files.readString(path).trim
    require(fingerprint.matches("[0-9a-f]{64}"), "Invalid Spark export fingerprint")
    val rows = mutable.Map.empty[(ReportScope, String), Long]
    val sentiments = Set("positive", "negative", "neutral")

    def readOutput(name: String, header: Vector[String])(scope: Array[String] => ReportScope): Unit = {
      val directory = root.resolve(name)
      require(Files.isRegularFile(directory.resolve("_SUCCESS")), "Incomplete Spark CSV output")
      val parts = Using.resource(Files.list(directory))(_.iterator().asScala.filter { file =>
        file.getFileName.toString.startsWith("part-") && file.getFileName.toString.endsWith(".csv")
      }.toVector.sorted)
      require(parts.nonEmpty, "Missing Spark CSV parts")
      val settings = new CsvParserSettings()
      settings.setIgnoreLeadingWhitespaces(false)
      settings.setIgnoreTrailingWhitespaces(false)
      settings.getFormat.setQuoteEscape('\\')
      settings.setUnescapedQuoteHandling(UnescapedQuoteHandling.RAISE_ERROR)
      parts.foreach { file =>
        Using.resource(Files.newBufferedReader(file)) { reader =>
          val parser = new CsvParser(settings)
          parser.beginParsing(reader)
          try {
            require(Option(parser.parseNext()).exists(_.toVector == header), "Unexpected Spark CSV header")
            Iterator.continually(parser.parseNext()).takeWhile(_ != null).foreach { row =>
              require(row.length == header.length && row.forall(value => value != null && !value.isBlank),
                "Malformed Spark CSV row")
              val sentiment = row(row.length - 2)
              val count = row.last.toLongOption.filter(n => n > 0 && row.last.forall(_.isDigit))
              require(sentiments(sentiment) && count.nonEmpty, "Invalid sentiment aggregate")
              val key = scope(row) -> sentiment
              require(!rows.contains(key), "Duplicate sentiment aggregate")
              rows.update(key, count.get)
            }
          } finally parser.stopParsing()
        }
      }
    }

    readOutput("feature_sentiment_by_product", Vector("parent_asin", "feature_normalized", "sentiment", "feedback_count"))(
      row => FeatureScope(row(0), row(1)))
    readOutput("general_sentiment_by_product", Vector("parent_asin", "sentiment", "feedback_count"))(
      row => GeneralScope(row(0)))
    require(Files.readString(path).trim == fingerprint, "Spark export changed during load")
    fingerprint -> rows.toMap.groupMap { case ((scope, _), _) => scope } { case ((_, label), count) => label -> count }
      .map { case (scope, values) =>
        val counts = values.toMap.withDefaultValue(0L)
        scope -> ReportStatistics(counts("positive"), counts("negative"), counts("neutral"))
      }
  }
}
