package reviewlens.llm

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat
import com.mongodb.{MongoException, ReadConcern, ReadPreference, TransactionOptions, WriteConcern}
import org.mongodb.scala._
import org.mongodb.scala.bson.{BsonArray, BsonDateTime, BsonNull, BsonString, Document}
import org.mongodb.scala.model.{Filters, IndexOptions, Indexes, Projections, Sorts, Updates}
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
                                submittedFeedbackIds: Vector[String], generatedAt: Instant, newIssueIds: Vector[String])
  final case class StoredIssue(issue: ExistingIssue, evidenceIds: Vector[String],
                               firstDetectedAt: Instant, lastUpdatedAt: Instant) {
    def evidenceCount: Int = evidenceIds.size
  }
  final case class PreviousState(report: StoredReport, context: PreviousReportContext)

  final case class StaleBase(expected: Long, actual: Long)
    extends IllegalStateException(s"Expected base report version $expected, found $actual")
  case object FeedbackAlreadyProcessed extends IllegalStateException("Submitted feedback was already processed in this scope")
  case object MissingIssue extends IllegalStateException("An existing issue was not found in this scope")

  /** The caller owns the existing MongoDB client. */
  def apply(client: MongoClient)(implicit ec: ExecutionContext): ReportRepository =
    new ReportRepository(client, "feature_reports", "issues")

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
      case _: GeneralScope => BsonNull()
    }))

  private def scopeFrom(row: Document): ReportScope =
    row.get("feature_normalized").collect { case value: BsonString => value }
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
      if (row.contains("new_issue_ids")) strings(row, "new_issue_ids") else Vector.empty)
  }

  private def issueFrom(row: Document): StoredIssue =
    StoredIssue(ExistingIssue(row.getString("_id"), row.getString("name"), row.getString("description")),
      strings(row, "evidence_ids"), date(row, "first_detected_at"), date(row, "last_updated_at"))

  private def hash(value: String): String =
    HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8)))
}

final class ReportRepository private[llm] (client: MongoClient, reportsName: String, issuesName: String)
                                          (implicit ec: ExecutionContext) {
  import ReportRepository._

  private val database = client.getDatabase("reviewlens")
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

  // Restrict the equality join to this scope and return only a membership marker.
  private[llm] def committedLookup(scope: ReportScope): Document = Document("$lookup" -> Document(
    "from" -> reportsName, "localField" -> "feedback_id", "foreignField" -> "submitted_feedback_ids",
    "pipeline" -> Vector(Document("$match" -> scopeFields(scope)), Document("$limit" -> 1),
      Document("$project" -> Document("_id" -> 1))), "as" -> "committed"))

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
    val knownIssues = report.input.existingIssues.map(_.issueId).toSet
    val output = report.output
    val cited = output.existingIssues.flatMap(_.evidenceIds) ++ output.newIssues.flatMap(_.evidenceIds)
    require(submitted.nonEmpty && cited.forall(submitted.toSet) &&
      output.existingIssues.forall(issue => knownIssues(issue.issueId) && issue.evidenceIds.nonEmpty) &&
      output.newIssues.forall(_.evidenceIds.nonEmpty), "Expected a validated report with submitted evidence")

    val scope = report.input.scope
    val group = scopeFields(scope)
    val stats = report.input.statistics
    val fields = group ++ Document(
      "version" -> (baseVersion + 1L), "positive_summary" -> output.positiveSummary,
      "negative_summary" -> output.negativeSummary, "recommendations" -> output.recommendations,
      "submitted_feedback_ids" -> submitted, "statistics" -> Document(
        "positive_count" -> stats.positiveCount, "negative_count" -> stats.negativeCount, "neutral_count" -> stats.neutralCount))

    // Include issue changes in the operation identity without duplicating them in the report document.
    val intent = Document("report" -> fields,
      "updates" -> output.existingIssues.map(update => Document("id" -> update.issueId, "evidence" -> update.evidenceIds)),
      "new" -> output.newIssues.map(issue => Document("name" -> issue.name,
        "description" -> issue.description, "evidence" -> issue.evidenceIds)))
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
                _ <- updateIssues(session, group, now, newIssueIds, output)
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

  private def updateIssues(session: ClientSession, group: Document, now: BsonDateTime,
                           newIssueIds: Vector[String], output: ReportOutput): Future[Unit] = {
    // A session runs one database operation at a time. Omitted issues never enter this update loop.
    val updates = output.existingIssues.foldLeft(Future.unit) { (prior, issue) =>
      prior.flatMap { _ =>
        val filter = Filters.and(group, Filters.equal("_id", issue.issueId))
        val update = Updates.combine(Updates.addEachToSet("evidence_ids", issue.evidenceIds: _*),
          Updates.set("last_updated_at", now))
        issues.updateOne(session, filter, update).toFuture().flatMap { result =>
          if (result.getMatchedCount == 1) Future.unit else Future.failed(MissingIssue)
        }
      }
    }
    val additions = output.newIssues.zip(newIssueIds).map { case (issue, id) =>
      group ++ Document("_id" -> id,
        "name" -> issue.name, "description" -> issue.description, "evidence_ids" -> issue.evidenceIds.distinct,
        "first_detected_at" -> now, "last_updated_at" -> now)
    }
    updates.flatMap { _ =>
      if (additions.isEmpty) Future.unit else issues.insertMany(session, additions).toFuture().map(_ => ())
    }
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
