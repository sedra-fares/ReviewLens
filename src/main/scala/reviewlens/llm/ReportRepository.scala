package reviewlens.llm

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat
import com.mongodb.{MongoException, ReadConcern, ReadPreference, TransactionOptions, WriteConcern}
import org.mongodb.scala._
import reviewlens.analytics.FeedbackSnapshot
import org.mongodb.scala.bson.{BsonArray, BsonDateTime, BsonNull, BsonString, Document}
import org.mongodb.scala.model.{Filters, IndexOptions, Indexes, Projections, Sorts}
import reviewlens.llm.LlmModels._
import reviewlens.llm.ReportGenerator.GeneratedReport
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Using}
import scala.util.control.NonFatal

object ReportRepository {
  final case class StoredReport(id: String, scope: ReportScope, version: Long, positiveSummary: String,
                                negativeSummary: String, statistics: ReportStatistics, recommendations: Vector[String],
                                submittedFeedbackIds: Vector[String], generatedAt: Instant, newIssueIds: Vector[String],
                                analyzedFeedbackIds: Set[String])
  final case class StoredIssue(issue: ExistingIssue, evidenceIds: Vector[String],
                               firstDetectedAt: Instant, lastUpdatedAt: Instant)
  final case class PreviousState(report: StoredReport, context: PreviousReportContext)

  final case class StaleBase(expected: Long, actual: Long)
    extends IllegalStateException(s"Expected base report version $expected, found $actual")
  case object FeedbackAlreadyProcessed extends IllegalStateException("Submitted feedback was already processed in this scope")

  /** The caller owns the existing MongoDB client. */
  def apply(client: MongoClient, env: Map[String, String] = sys.env)(implicit ec: ExecutionContext): ReportRepository =
    new ReportRepository(client, "feature_reports", "issues", FeedbackSnapshot.database(env))

  def main(args: Array[String]): Unit = {
    require(args.isEmpty, "Configure the database with MONGODB_URI")
    implicit val ec: ExecutionContext = ExecutionContext.global
    val uri = sys.env.getOrElse("MONGODB_URI", throw new IllegalArgumentException("MONGODB_URI is required"))
    try Using.resource(MongoClient(uri)) { client =>
      Await.result(apply(client).initialize(), 60.seconds)
      println("Initialized feature_reports and issues indexes")
    } catch {
      case NonFatal(error) => throw new IllegalStateException(s"Report initialization failed (${error.getClass.getSimpleName})")
    }
  }

  private def scopeFields(scope: ReportScope): Document = Document(
    "parent_asin" -> scope.parentAsin,
    "feature_normalized" -> (scope match {
      case FeatureScope(_, feature) => BsonString(feature)
      case _: GeneralScope | _: ProductScope => BsonNull()
    }))

  private def scopeFrom(row: Document): ReportScope =
    if (row.contains("analyzed_feedback_ids")) ProductScope(row.getString("parent_asin"))
    else row.get("feature_normalized").collect { case value: BsonString => value }
      .fold[ReportScope](GeneralScope(row.getString("parent_asin")))(feature =>
        FeatureScope(row.getString("parent_asin"), feature.getValue))

  private def strings(row: Document, field: String): Vector[String] =
    row.get[BsonArray](field).get.getValues.asScala.iterator.map(_.asString().getValue).toVector

  private def date(row: Document, field: String): Instant =
    Instant.ofEpochMilli(row.get[BsonDateTime](field).get.getValue)

  private def reportFrom(row: Document): StoredReport = {
    val stats = row.get[org.bson.BsonDocument]("statistics").get
    StoredReport(row.getString("_id"), scopeFrom(row), row.getLong("version"),
      row.getString("positive_summary"), row.getString("negative_summary"),
      ReportStatistics(stats.getInt64("positive_count").getValue, stats.getInt64("negative_count").getValue,
        stats.getInt64("neutral_count").getValue),
      strings(row, "recommendations"), strings(row, "submitted_feedback_ids"), date(row, "generated_at"),
      if (row.contains("new_issue_ids")) strings(row, "new_issue_ids") else Vector.empty,
      if (row.contains("analyzed_feedback_ids")) strings(row, "analyzed_feedback_ids").toSet else Set.empty)
  }

  private def issueFrom(row: Document): StoredIssue =
    StoredIssue(ExistingIssue(row.getString("_id"), row.getString("name"), row.getString("description")),
      if (row.contains("evidence_ids")) strings(row, "evidence_ids") else Vector.empty, date(row, "first_detected_at"), date(row, "last_updated_at"))

  private def hash(value: String): String =
    HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8)))
}

final class ReportRepository private[llm] (client: MongoClient, reportsName: String, issuesName: String,
                                          databaseName: String = FeedbackSnapshot.database(Map.empty))
                                          (implicit ec: ExecutionContext) {
  import ReportRepository._

  private val database = client.getDatabase(databaseName)
  private val reports = database.getCollection(reportsName)
    .withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY)
    .withWriteConcern(WriteConcern.MAJORITY)
  private val issues = database.getCollection(issuesName)
    .withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY)
    .withWriteConcern(WriteConcern.MAJORITY)
  private val latestFirst = Sorts.descending("version")
  private val byIssueId = Sorts.ascending("_id")
  private val transactions = TransactionOptions.builder().readPreference(ReadPreference.primary())
    .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build()

  /** Create the two collections through their indexes before reading or saving reports. */
  def initialize(): Future[Unit] = for {
    _ <- reports.createIndex(Indexes.compoundIndex(Indexes.ascending("parent_asin", "feature_normalized"),
      Indexes.descending("version")), IndexOptions().unique(true).name("scope_version")).toFuture()
    _ <- reports.createIndex(Indexes.ascending("parent_asin", "feature_normalized", "submitted_feedback_ids"),
      IndexOptions().unique(true).name("scope_submitted_feedback")).toFuture()
    _ <- issues.createIndex(Indexes.ascending("parent_asin", "feature_normalized", "_id"),
      IndexOptions().name("scope_issues")).toFuture()
  } yield ()

  def hasLegacyReports(): Future[Boolean] =
    reports.find(Filters.exists("analyzed_feedback_ids", false)).projection(Projections.include("_id"))
      .limit(1).headOption().map(_.nonEmpty)

  def latestReport(scope: ReportScope): Future[Option[StoredReport]] =
    reports.find(scopeFields(scope)).sort(latestFirst).limit(1).headOption().map(_.map(reportFrom))

  def existingIssues(scope: ReportScope): Future[Vector[StoredIssue]] =
    issues.find(scopeFields(scope)).sort(byIssueId).toFuture().map(_.map(issueFrom).toVector)

  /** Read the base report and its issues from one snapshot. */
  def previousState(scope: ReportScope): Future[Option[PreviousState]] = transaction { session =>
    val group = scopeFields(scope)
    reports.find(session, group).sort(latestFirst).limit(1).headOption().flatMap {
      case None => Future.successful(None)
      case Some(row) =>
        val base = reportFrom(row)
        issues.find(session, group).sort(byIssueId).toFuture().map { rows =>
          Some(PreviousState(base, PreviousReportContext(base.positiveSummary, base.negativeSummary,
            base.recommendations, rows.map(row => issueFrom(row).issue).toVector)))
        }
    }
  }

  def processedFeedbackIds(scope: ReportScope): Future[Set[String]] =
    reports.find(scopeFields(scope)).projection(Projections.include("submitted_feedback_ids"))
      .foldLeft(Set.empty[String])((ids, row) => ids ++ strings(row, "submitted_feedback_ids")).toFuture()

  def saveInitial(report: GeneratedReport[InitialReport]): Future[StoredReport] = save(0L, report)

  def saveIncremental(baseVersion: Long, report: GeneratedReport[IncrementalReport]): Future[StoredReport] = {
    require(baseVersion > 0 && baseVersion < Long.MaxValue, "Expected a valid incremental base version")
    save(baseVersion, report)
  }

  private def save(baseVersion: Long, report: GeneratedReport[ReportInput]): Future[StoredReport] = {
    val submitted = report.submittedFeedbackIds
    require(report.input.scope.isInstanceOf[ProductScope], "Only overall product reports can be saved")
    val output = report.output
    require(submitted.nonEmpty, "Expected a validated report with submitted feedback")

    val scope = report.input.scope
    val group = scopeFields(scope)
    val stats = report.input.statistics
    val baseFields = group ++ Document(
      "version" -> (baseVersion + 1L), "positive_summary" -> output.positiveSummary,
      "negative_summary" -> output.negativeSummary, "recommendations" -> output.recommendations,
      "submitted_feedback_ids" -> submitted, "statistics" -> Document(
        "positive_count" -> stats.positiveCount, "negative_count" -> stats.negativeCount, "neutral_count" -> stats.neutralCount))

    val snapshot = report.input.snapshot.getOrElse(throw new IllegalArgumentException("Product reports require snapshot membership"))
    require(snapshot.statistics.total == stats && submitted.forall(snapshot.feedbackIds),
      "Invalid product snapshot or submitted feedback IDs")
    val fields = baseFields ++ Document("analyzed_feedback_ids" -> snapshot.feedbackIds.toVector.sorted)

    // Include new issues in the write identity without duplicating them in the report.
    val intent = Document("report" -> fields,
      "new" -> output.newIssues.map(issue => Document("name" -> issue.name, "description" -> issue.description)))
    val reportId = hash(intent.toJson())
    val newIssueIds = output.newIssues.indices.map(index => hash(s"$reportId:$index")).toVector
    val operation = Filters.equal("_id", reportId)

    transaction { session =>
      reports.find(session, operation).limit(1).headOption().flatMap {
        case Some(committed) => Future.successful(reportFrom(committed))
        case None =>
          reports.find(session, group).sort(latestFirst).limit(1).headOption().flatMap { latest =>
            val actual = latest.fold(0L)(_.getLong("version"))
            if (actual != baseVersion) Future.failed(StaleBase(baseVersion, actual))
            else {
              val dateMillis = latest.fold(System.currentTimeMillis())(row =>
                math.max(System.currentTimeMillis(), date(row, "generated_at").toEpochMilli + 1L))
              val now = BsonDateTime(dateMillis)
              val row = fields ++ Document("_id" -> reportId, "generated_at" -> now, "new_issue_ids" -> newIssueIds)
              val overlap = Filters.and(group, Filters.in("submitted_feedback_ids", submitted: _*))
              for {
                duplicate <- reports.find(session, overlap).limit(1).headOption()
                _ <- if (duplicate.isDefined) Future.failed(FeedbackAlreadyProcessed) else Future.unit
                _ <- reports.insertOne(session, row).toFuture()
                _ <- insertIssues(session, group, now, newIssueIds, output)
              } yield reportFrom(row)
            }
          }
      }
    }.recoverWith { case error: MongoException =>
      // An acknowledged prior commit wins even if this attempt saw a duplicate key or lost the reply.
      latestReport(scope).flatMap { current =>
        reports.find(operation).limit(1).headOption().flatMap {
          case Some(committed) => Future.successful(reportFrom(committed))
          case None =>
            val version = current.fold(0L)(_.version)
            if (version != baseVersion && !error.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL))
              Future.failed(StaleBase(baseVersion, version))
            else Future.failed(error)
        }
      }
    }
  }

  private def insertIssues(session: ClientSession, group: Document, now: BsonDateTime,
                           newIssueIds: Vector[String], output: ReportOutput): Future[Unit] = {
    val additions = output.newIssues.zip(newIssueIds).map { case (issue, id) =>
      group ++ Document("_id" -> id, "name" -> issue.name, "description" -> issue.description,
        "first_detected_at" -> now, "last_updated_at" -> now)
    }
    if (additions.isEmpty) Future.unit else issues.insertMany(session, additions).toFuture().map(_ => ())
  }

  private def transaction[A](work: ClientSession => Future[A]): Future[A] =
    client.startSession().toFuture().flatMap { session =>
      val transactionSession = new ScalaClientSession(session)
      def commit(retries: Int): Future[Unit] =
        transactionSession.commitTransaction().toFuture().recoverWith {
          case error: MongoException if retries > 0 && error.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL) =>
            commit(retries - 1)
        }

      val result = Future.unit.flatMap { _ =>
        session.startTransaction(transactions)
        work(session)
      }.flatMap(value => commit(2).map(_ => value))
      result.transformWith {
        case Success(value) =>
          session.close()
          Future.successful(value)
        case Failure(error) =>
          val abort = if (session.hasActiveTransaction) transactionSession.abortTransaction().toFuture() else Future.unit
          abort.recover { case NonFatal(_) => () }.flatMap { _ =>
            session.close()
            Future.failed(error)
          }
      }
    }
}
