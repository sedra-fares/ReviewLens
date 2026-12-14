package reviewlens.llm

import java.io.{InputStreamReader, Reader}
import java.nio.charset.StandardCharsets.UTF_8
import com.univocity.parsers.csv.{CsvParser, CsvParserSettings, UnescapedQuoteHandling}
import org.mongodb.scala._
import org.mongodb.scala.bson.BsonString
import reviewlens.analytics.{FeedbackSnapshot, SparkSqlSnapshot}
import reviewlens.llm.LlmModels._
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.util.control.NonFatal

private[llm] object SparkGridFSStatistics {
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
    load(() => SparkSqlSnapshot.usingStore(env)(store => read(store, env.get("SPARKSQL_EXPECTED_SNAPSHOT_ID"))),
      () => FeedbackSnapshot.fingerprint(client, env, observe),
      () => membership.iterator.map { case (product, ids) => product -> ids.toSet }.toMap)
  }

  def read(store: SparkSqlSnapshot.Store, expectedSnapshot: Option[String] = None): (String, Map[ReportScope, ReportStatistics]) = {
    val aggregates = new Aggregates
    val fingerprint = SparkSqlSnapshot.read(store, expectedSnapshot) { (group, input) =>
      if (Aggregates.Headers.contains(group))
        aggregates.add(group, new InputStreamReader(input, UTF_8))
    }
    fingerprint -> aggregates.result
  }

  def load(readSnapshot: () => (String, Map[ReportScope, ReportStatistics]), fingerprint: () => Future[String],
           membership: () => Map[String, Set[String]])(implicit ec: ExecutionContext): Future[Map[String, ProductSnapshot]] =
    Future(blocking(readSnapshot())).recoverWith {
      case _: SparkSqlSnapshot.Missing =>
        Future.failed(new StartupFailure("No complete Spark SQL GridFS snapshot is published. Run Spark SQL before reporting."))
      case error: SparkSqlSnapshot.Invalid =>
        Future.failed(new StartupFailure(s"${error.getMessage}. Rerun Spark SQL before reporting."))
      case NonFatal(_) =>
        Future.failed(new StartupFailure("Spark SQL GridFS snapshot is missing, incomplete, or invalid. Rerun Spark SQL."))
    }.flatMap { case (expected, counts) =>
      Future.unit.flatMap(_ => fingerprint()).recoverWith {
        case NonFatal(_) => Future.failed(new StartupFailure("Could not verify the Spark SQL GridFS snapshot against MongoDB feedback."))
      }.map { actual =>
        if (actual != expected) throw new StartupFailure("Spark SQL GridFS snapshot is stale. Rerun Spark SQL before reporting.")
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

  object Aggregates {
    val Headers: Map[String, Vector[String]] = Map(
      "feature_sentiment_by_product" -> Vector("parent_asin", "feature_normalized", "sentiment", "feedback_count"),
      "general_sentiment_by_product" -> Vector("parent_asin", "sentiment", "feedback_count")
    )
  }

  final class Aggregates {
    private val rows = mutable.Map.empty[(ReportScope, String), Long]
    private val sentiments = Set("positive", "negative", "neutral")

    def add(group: String, reader: Reader): Unit = {
      val header = Aggregates.Headers(group)
      val settings = new CsvParserSettings()
      settings.setIgnoreLeadingWhitespaces(false)
      settings.setIgnoreTrailingWhitespaces(false)
      settings.setAutoClosingEnabled(false)
      settings.setReadInputOnSeparateThread(false)
      settings.getFormat.setQuoteEscape('\\')
      settings.setUnescapedQuoteHandling(UnescapedQuoteHandling.RAISE_ERROR)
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
          val scope = if (group == "feature_sentiment_by_product") FeatureScope(row(0), row(1))
            else GeneralScope(row(0))
          val key = scope -> sentiment
          require(!rows.contains(key), "Duplicate sentiment aggregate")
          rows.update(key, count.get)
        }
      } finally parser.stopParsing()
    }

    def result: Map[ReportScope, ReportStatistics] =
      rows.toMap.groupMap { case ((scope, _), _) => scope } { case ((_, label), count) => label -> count }
        .map { case (scope, values) =>
          val counts = values.toMap.withDefaultValue(0L)
          scope -> ReportStatistics(counts("positive"), counts("negative"), counts("neutral"))
        }
  }
}
