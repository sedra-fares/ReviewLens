package reviewlens.llm

import java.nio.file.{Files, Path}
import java.time.Instant
import com.univocity.parsers.csv.{CsvParser, CsvParserSettings, UnescapedQuoteHandling}
import org.mongodb.scala._
import org.mongodb.scala.model.{Filters, Projections}
import java.util.concurrent.TimeUnit
import reviewlens.analytics.FeedbackSnapshot
import reviewlens.llm.LlmModels._
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters._
import scala.util.Using
import scala.util.control.NonFatal

private[llm] object SparkCsvStatistics {
  final class StartupFailure(message: String) extends IllegalStateException(message)

  def fromEnvironment(client: MongoClient, env: Map[String, String])(implicit ec: ExecutionContext): Future[ScopedStatisticsProvider] = {
    require(FeedbackSnapshot.database(env) == "reviewlens", "Reporting requires MONGODB_DATABASE=reviewlens")
    val feedback = client.getDatabase("reviewlens").getCollection(FeedbackSnapshot.collection(env))
      .withReadPreference(com.mongodb.ReadPreference.primary()).withReadConcern(com.mongodb.ReadConcern.MAJORITY)
    load(Path.of(env.getOrElse("SPARKSQL_OUTPUT_PATH", FeedbackSnapshot.DefaultOutput)),
      () => FeedbackSnapshot.fingerprint(client, env), (scope, ids) => {
        val filter = Filters.and(FeedbackRepository.unprocessedFilter(scope, ids),
          Filters.in("sentiment", "positive", "negative", "neutral"))
        feedback.find(filter).projection(Projections.fields(Projections.include("feedback_id"), Projections.excludeId())).limit(ids.size)
          .maxTime(10, TimeUnit.SECONDS).toFuture().map(rows => rows.map(_.getString("feedback_id")).toSet == ids)
      })
  }

  def load(root: Path, fingerprint: () => Future[String],
           contains: (ReportScope, Set[String]) => Future[Boolean])(implicit ec: ExecutionContext): Future[ScopedStatisticsProvider] =
    Future(blocking(read(root))).recoverWith {
      case NonFatal(_) => Future.failed(new StartupFailure("Spark CSV export is missing, incomplete, or invalid. Rerun Spark SQL."))
    }.flatMap { case (expected, counts) =>
      Future.unit.flatMap(_ => fingerprint()).recoverWith {
        case NonFatal(_) => Future.failed(new StartupFailure("Could not verify the Spark export against MongoDB."))
      }.map { actual =>
        if (actual != expected) throw new StartupFailure("Spark CSV export is stale. Rerun Spark SQL before reporting.")
        // The historical workflow keeps writers stopped. Reuse these immutable counts for this job.
        new ScopedStatisticsProvider {
          override def verified(scope: ReportScope, cutoff: Instant, ids: Set[String]): Future[Option[ReportStatistics]] =
            counts.get(scope) match {
              case Some(stats) if ids.nonEmpty && ids.size <= FeedbackRepository.MaxEvidence && !ids.exists(_.isBlank) =>
                Future.unit.flatMap(_ => contains(scope, ids)).map(Option.when(_)(stats))
                  .recover { case NonFatal(_) => None }
              case _ => Future.successful(None)
            }
        }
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
