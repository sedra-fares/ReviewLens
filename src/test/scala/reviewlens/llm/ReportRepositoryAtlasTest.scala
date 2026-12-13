package reviewlens.llm

import java.util.UUID
import com.fasterxml.jackson.databind.ObjectMapper
import org.mongodb.scala.MongoClient
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{Filters, IndexOptions, Indexes, Updates}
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
  private val scope = ProductScope("DEMO-A")
  private val statistics = ReportStatistics(40, 17, 0)
  private val initialOutput = ReportOutput("Lasts all day.", "Some batteries drain overnight.",
    Vector(NewIssue("Overnight drain", "Battery drains while idle."),
      NewIssue("Loose connector", "Connector did not sit securely.")),
    Vector("Test standby power use."))

  private def await[A](action: Future[A]): A = Await.result(action, 60.seconds)

  private def evidence(ids: String*): Vector[FeedbackEvidence] =
    ids.map(id => FeedbackEvidence(id, "Synthetic text omitted from persisted documents", Negative)).toVector

  private def initial(group: ProductScope, ids: Vector[FeedbackEvidence], output: ReportOutput) =
    GeneratedReport(InitialReport(group, statistics, ids, Some(snapshot(statistics, ids))), output, None)

  private def increment(group: ProductScope, previous: PreviousReportContext, ids: Vector[FeedbackEvidence],
                        output: ReportOutput) =
    {
      val counts = statistics.copy(negativeCount = 19)
      GeneratedReport(IncrementalReport(group, counts, ids, previous, Some(snapshot(counts, ids))), output, None)
    }

  private def snapshot(counts: ReportStatistics, rows: Vector[FeedbackEvidence]): ProductSnapshot =
    ProductSnapshot(ProductStatistics(counts, counts, Vector.empty), rows.map(_.feedbackId).toSet)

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
        verifyPersistence(repository, database.getCollection(issuesName))
        val reports = database.getCollection(reportsName)
        val issues = database.getCollection(issuesName)
        assert(await(reports.countDocuments().toFuture()) == 6L)
        assert(await(issues.countDocuments().toFuture()) == 3L)
        val mapper = new ObjectMapper()
        def fields(json: String): Set[String] = mapper.readTree(json).fieldNames().asScala.toSet
        assert(fields(await(reports.find().limit(1).head()).toJson()) == Set("_id", "parent_asin",
          "feature_normalized", "version", "positive_summary", "negative_summary", "statistics",
          "recommendations", "submitted_feedback_ids", "generated_at", "new_issue_ids", "analyzed_feedback_ids"))
        assert(fields(await(issues.find(Filters.exists("evidence_ids", false)).limit(1).head()).toJson()) == Set("_id", "parent_asin",
          "feature_normalized", "name", "description", "first_detected_at", "last_updated_at"))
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

  private def verifyPersistence(repository: ReportRepository, issueData: org.mongodb.scala.MongoCollection[Document]): Unit = {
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
    val legacyId = version1.newIssueIds.last
    await(issueData.updateOne(Filters.equal("_id", legacyId), Updates.set("evidence_ids", Vector("f2"))).toFuture())
    val firstIssues = await(repository.existingIssues(scope))
    assert(version1.newIssueIds.toSet == firstIssues.map(_.issue.issueId).toSet)
    assert(state.context.issues == firstIssues.map(_.issue))

    val output = initialOutput.copy(negativeSummary = "Overnight drain and charging failures were reported.",
      newIssues = Vector(NewIssue("Charging failure", "Battery stopped charging.")))
    val update = increment(scope, state.context, evidence("f4", "f5", "f6"), output)
    val version2 = await(repository.saveIncremental(1, update))
    assert(version2.version == 2 && version2.id != version1.id && version2.generatedAt.isAfter(version1.generatedAt))
    assert(version2.submittedFeedbackIds == Vector("f4", "f5", "f6") && version2.statistics.negativeCount == 19)
    assert(await(repository.latestReport(scope)).contains(version2))
    assert(await(repository.saveIncremental(1, update)) == version2)
    assert(await(repository.saveInitial(first)) == version1)
    val secondIssues = await(repository.existingIssues(scope))
    assert(firstIssues.forall(secondIssues.contains))
    assert(secondIssues.find(_.issue.issueId == legacyId).exists(_.evidenceIds == Vector("f2")))
    assert(version2.newIssueIds == secondIssues.filter(_.issue.name == "Charging failure").map(_.issue.issueId))
    val processed = Set("f1", "f2", "f3", "f4", "f5", "f6")
    assert(await(repository.processedFeedbackIds(scope)) == processed)

    val latest = await(repository.previousState(scope)).get
    val stale = increment(scope, state.context, evidence("stale"), output.copy(
      newIssues = Vector.empty))
    assert(Try(await(repository.saveIncremental(1, stale))).failed.get == StaleBase(1, 2))
    val duplicate = increment(scope, latest.context, evidence("f4", "duplicate-spare"), output.copy(
      newIssues = Vector.empty))
    assert(Try(await(repository.saveIncremental(2, duplicate))).failed.get == FeedbackAlreadyProcessed)

    // A duplicate issue name violates a test-only index after the report insert.
    await(issueData.createIndex(Indexes.ascending("name"), IndexOptions().unique(true)).toFuture())
    val rollback = increment(scope, latest.context, evidence("rollback"), output.copy(
      newIssues = Vector(NewIssue("Would be rolled back", "No issue should persist."),
        NewIssue("Overnight drain", "Triggers duplicate key."))))
    assert(Try(await(repository.saveIncremental(2, rollback))).isFailure)
    assert(await(repository.latestReport(scope)).contains(version2))
    assert(await(repository.existingIssues(scope)) == secondIssues)
    assert(await(repository.processedFeedbackIds(scope)) == processed)

    val noNew = increment(scope, latest.context, evidence("f7"), output.copy(
      newIssues = Vector.empty))
    val version3 = await(repository.saveIncremental(2, noNew))
    assert(version3.newIssueIds.isEmpty && await(repository.saveIncremental(2, noNew)) == version3)

    // Reuse one ID across different scopes to verify both report history and tracking isolation.
    Vector(ProductScope("DEMO-B"), ProductScope("DEMO-C"), ProductScope("DEMO-D")).foreach { other =>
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
