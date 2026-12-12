package reviewlens.llm

import java.util.UUID
import com.fasterxml.jackson.databind.ObjectMapper
import org.mongodb.scala.MongoClient
import reviewlens.llm.LlmModels._
import reviewlens.llm.ReportGenerator.GeneratedReport
import reviewlens.llm.ReportRepository._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}
import scala.util.control.NonFatal

/** Opt-in transaction checks using two fresh collections with synthetic data. */
object ReportRepositoryAtlasTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private val scope = FeatureScope("DEMO-A", "battery")
  private val statistics = ReportStatistics(40, 17, 0)
  private val initialOutput = ReportOutput("Lasts all day.", "Some batteries drain overnight.", Vector.empty,
    Vector(NewIssue("Overnight drain", "Battery drains while idle.", Vector("f1")),
      NewIssue("Loose connector", "Connector did not sit securely.", Vector("f2"))),
    Vector("Test standby power use."))

  private def await[A](action: Future[A]): A = Await.result(action, 60.seconds)

  private def evidence(ids: String*): Vector[FeedbackEvidence] =
    ids.map(id => FeedbackEvidence(id, Opinion("Synthetic text omitted from persisted documents"), Negative)).toVector

  private def initial(group: ReportScope, ids: Vector[FeedbackEvidence], output: ReportOutput) =
    GeneratedReport(InitialReport(group, statistics, ids), output, None)

  private def increment(group: ReportScope, previous: PreviousReportContext, ids: Vector[FeedbackEvidence],
                        output: ReportOutput) =
    GeneratedReport(IncrementalReport(group, statistics.copy(negativeCount = 19), ids, previous), output, None)

  def main(args: Array[String]): Unit = {
    require(args.isEmpty, "Configure the Atlas connection using MONGODB_URI")
    val uri = sys.env.getOrElse("MONGODB_URI", throw new IllegalArgumentException("MONGODB_URI is required"))
    try Using.resource(MongoClient(uri)) { client =>
      val suffix = UUID.randomUUID().toString.replace("-", "")
      val reportsName = s"test_feature_reports_$suffix"
      val issuesName = s"test_issues_$suffix"
      val repository = new ReportRepository(client, reportsName, issuesName)
      val database = client.getDatabase("reviewlens")
      try {
        await(repository.initialize())
        verifyPersistence(repository)
        val reports = database.getCollection(reportsName)
        val issues = database.getCollection(issuesName)
        assert(await(reports.countDocuments().toFuture()) == 6L)
        assert(await(issues.countDocuments().toFuture()) == 3L)
        val mapper = new ObjectMapper()
        def fields(json: String): Set[String] = mapper.readTree(json).fieldNames().asScala.toSet
        assert(fields(await(reports.find().limit(1).head()).toJson()) == Set("_id", "parent_asin",
          "feature_normalized", "version", "positive_summary", "negative_summary", "statistics",
          "recommendations", "submitted_feedback_ids", "generated_at", "new_issue_ids"))
        assert(fields(await(issues.find().limit(1).head()).toJson()) == Set("_id", "parent_asin",
          "feature_normalized", "name", "description", "evidence_ids", "first_detected_at", "last_updated_at"))
        println("PASS Atlas transaction support, report versions, scoped issues, rollback, retries, and exact processed IDs")
      } finally {
        try await(database.getCollection(reportsName).drop().toFuture())
        finally await(database.getCollection(issuesName).drop().toFuture())
      }
      println("Removed both isolated test collections")
    } catch {
      case NonFatal(error) =>
        val at = error.getStackTrace.filter(_.getClassName.startsWith("reviewlens.llm")).take(3).mkString(", ")
        throw new IllegalStateException(s"Atlas report test failed (${error.getClass.getSimpleName}) at $at")
    }
  }

  private def verifyPersistence(repository: ReportRepository): Unit = {
    assert(await(repository.latestReport(scope)).isEmpty)
    assert(await(repository.previousState(scope)).isEmpty)
    assert(await(repository.processedFeedbackIds(scope)).isEmpty)

    val first = initial(scope, evidence("f1", "f2", "f3"), initialOutput)
    val version1 = await(repository.saveInitial(first))
    assert(version1.version == 1 && version1.statistics == statistics)
    assert(version1.submittedFeedbackIds == Vector("f1", "f2", "f3"))
    assert(await(repository.saveInitial(first)) == version1)
    val state = await(repository.previousState(scope)).get
    assert(state.report == version1 && state.context.recommendations == initialOutput.recommendations)
    val firstIssues = await(repository.existingIssues(scope))
    assert(version1.newIssueIds.toSet == firstIssues.map(_.issue.issueId).toSet)
    assert(state.context.issues == firstIssues.map(_.issue))
    val drain = firstIssues.find(_.issue.name == "Overnight drain").get
    val omitted = firstIssues.find(_.issue.name == "Loose connector").get

    val output = initialOutput.copy(negativeSummary = "Overnight drain and charging failures were reported.",
      existingIssues = Vector(ExistingIssueUpdate(drain.issue.issueId, Vector("f4"))),
      newIssues = Vector(NewIssue("Charging failure", "Battery stopped charging.", Vector("f5"))))
    val update = increment(scope, state.context, evidence("f4", "f5", "f6"), output)
    val version2 = await(repository.saveIncremental(1, update))
    assert(version2.version == 2 && version2.id != version1.id && version2.generatedAt.isAfter(version1.generatedAt))
    assert(version2.submittedFeedbackIds == Vector("f4", "f5", "f6") && version2.statistics.negativeCount == 19)
    assert(await(repository.latestReport(scope)).contains(version2))
    assert(await(repository.saveIncremental(1, update)) == version2)
    assert(await(repository.saveInitial(first)) == version1)
    val secondIssues = await(repository.existingIssues(scope))
    assert(secondIssues.find(_.issue.issueId == omitted.issue.issueId).contains(omitted))
    val updated = secondIssues.find(_.issue.issueId == drain.issue.issueId).get
    assert(updated.evidenceIds == Vector("f1", "f4") && updated.evidenceCount == 2)
    assert(updated.firstDetectedAt == drain.firstDetectedAt && updated.lastUpdatedAt == version2.generatedAt)
    assert(secondIssues.find(_.issue.name == "Charging failure").exists(_.evidenceIds == Vector("f5")))
    assert(version2.newIssueIds == secondIssues.filter(_.issue.name == "Charging failure").map(_.issue.issueId))
    val processed = Set("f1", "f2", "f3", "f4", "f5", "f6")
    assert(await(repository.processedFeedbackIds(scope)) == processed)

    val latest = await(repository.previousState(scope)).get
    val stale = increment(scope, state.context, evidence("stale"), output.copy(
      existingIssues = Vector.empty, newIssues = Vector.empty))
    assert(Try(await(repository.saveIncremental(1, stale))).failed.get == StaleBase(1, 2))
    val duplicate = increment(scope, latest.context, evidence("f4", "duplicate-spare"), output.copy(
      existingIssues = Vector(ExistingIssueUpdate(drain.issue.issueId, Vector("f4"))), newIssues = Vector.empty))
    assert(Try(await(repository.saveIncremental(2, duplicate))).failed.get == FeedbackAlreadyProcessed)

    // The report insert and a valid issue update happen before the missing issue triggers rollback.
    val missing = ExistingIssue("missing", "Missing issue", "Synthetic rollback trigger.")
    val badContext = latest.context.copy(issues = latest.context.issues :+ missing)
    val rollbackOutput = output.copy(existingIssues = Vector(
      ExistingIssueUpdate(drain.issue.issueId, Vector("rollback")),
      ExistingIssueUpdate(missing.issueId, Vector("rollback"))),
      newIssues = Vector(NewIssue("Rolled back issue", "No issue should persist.", Vector("rollback"))))
    val rollback = increment(scope, badContext, evidence("rollback"), rollbackOutput)
    assert(Try(await(repository.saveIncremental(2, rollback))).failed.get == MissingIssue)
    assert(await(repository.latestReport(scope)).contains(version2))
    assert(await(repository.existingIssues(scope)) == secondIssues)
    assert(await(repository.processedFeedbackIds(scope)) == processed)

    val noNew = increment(scope, latest.context, evidence("f7"), output.copy(
      existingIssues = Vector(ExistingIssueUpdate(drain.issue.issueId, Vector("f7"))), newIssues = Vector.empty))
    val version3 = await(repository.saveIncremental(2, noNew))
    assert(version3.newIssueIds.isEmpty && await(repository.saveIncremental(2, noNew)) == version3)

    // Reuse one ID across different scopes to verify both report history and tracking isolation.
    Vector(GeneralScope("DEMO-A"), FeatureScope("DEMO-A", "display"), FeatureScope("DEMO-B", "battery")).foreach { other =>
      assert(await(repository.latestReport(other)).isEmpty && await(repository.processedFeedbackIds(other)).isEmpty)
      val otherReport = initial(other, evidence("f1"), initialOutput.copy(newIssues = Vector.empty))
      assert(await(repository.saveInitial(otherReport)).version == 1)
      assert(await(repository.latestReport(other)).exists(_.scope == other))
      assert(await(repository.processedFeedbackIds(other)) == Set("f1"))
      assert(await(repository.existingIssues(other)).isEmpty)
    }
    assert(await(repository.processedFeedbackIds(scope)) == processed + "f7")
  }
}
