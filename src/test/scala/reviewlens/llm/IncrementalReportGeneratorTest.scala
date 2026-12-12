package reviewlens.llm

import java.nio.charset.StandardCharsets.UTF_8
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import reviewlens.llm.LlmClient.Completion
import reviewlens.llm.LlmModels._
import reviewlens.llm.ReportGenerator._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

object IncrementalReportGeneratorTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private val mapper = new ObjectMapper()
  private val scope = FeatureScope("DEMO", "battery")
  private val stats = ReportStatistics(14, 7, 0)
  private val previous = PreviousReportContext("Customers praised all-day battery life.", "Overnight drain was reported.",
    Vector("Check standby power use."), Vector(
      ExistingIssue("issue-1", "Overnight drain", "Battery drains during standby."),
      ExistingIssue("issue-2", "Loose connector", "The connector does not sit securely.")))
  private val drain = FeedbackEvidence("late-drain", Opinion("drained while idle overnight"), Negative)
  private val charging = FeedbackEvidence("new-charge", Opinion("stopped charging"), Negative)
  private val positive = FeedbackEvidence("new-praise", Opinion("lasts all day"), Positive)
  private val model = LlmConfig.DefaultModel

  // Capture the generated prompt through the mocked client and reject any full-scope read.
  private def fixture(rows: Vector[FeedbackEvidence], requested: Set[String])(
      response: JsonNode => Either[LlmClient.Error, Completion]): ReportGenerator =
    new ReportGenerator(_ => throw new AssertionError("Incremental report must not load the full group"),
      (queryScope, ids) => {
        assert(queryScope == scope && ids == requested)
        Future.successful(rows)
      },
      (messages, name, schema, max) => {
        assert(max == MaxCompletionTokens)
        assert(LlmClient.requestBody(model, messages, name, schema, max).getBytes(UTF_8).length <= MaxRequestBytes)
        response(mapper.readTree(messages.last.content))
      }, model)

  private def run(generator: ReportGenerator, ids: Set[String], context: PreviousReportContext = previous) =
    Await.result(generator.generateIncremental(scope, ids, stats, context), 10.seconds)

  private def response(): ObjectNode = mapper.readTree(
    """{"positive_summary":"Prior feedback praised all-day battery life.",
      |"negative_summary":"New feedback describes overnight drain and a charging failure.",
      |"existing_issues":[{"issue_id":"I1","evidence_ids":["F2"]}],
      |"new_issues":[{"name":"Charging failure","description":"The battery stopped charging.","evidence_ids":["F1"]}],
      |"recommendations":["Check standby power use.","Investigate charging failure."]}""".stripMargin)
    .asInstanceOf[ObjectNode]

  private def reply(value: ObjectNode): Either[LlmClient.Error, Completion] = Right(Completion(value, None))

  private def assertContext(data: JsonNode): Unit = {
    assert(data.path("mode").asText() == "incremental")
    assert(data.path("statistics").path("positive_count").asLong() == 14)
    assert(data.path("statistics").path("negative_count").asLong() == 7)
    val context = data.path("previous_report")
    assert(context.path("positive_summary").asText() == previous.positiveSummary)
    assert(context.path("negative_summary").asText() == previous.negativeSummary)
    assert(context.path("recommendations").elements().asScala.map(_.asText()).toVector == previous.recommendations)
    val issues = context.path("existing_issues").elements().asScala.map { node =>
      ExistingIssue(node.path("issue_id").asText(), node.path("name").asText(), node.path("description").asText())
    }.toVector
    assert(issues == previous.issues.zipWithIndex.map { case (issue, index) => issue.copy(issueId = s"I${index + 1}") })
  }

  private def idsIn(data: JsonNode): Vector[String] =
    data.path("evidence").elements().asScala.map(_.path("feedback_id").asText()).toVector

  def main(args: Array[String]): Unit = {
    // Confirm eligibility comes from the exact scope and ID set, regardless of event time.
    val ids = Set(drain.feedbackId, charging.feedbackId)
    val filter = mapper.readTree(FeedbackRepository.unprocessedFilter(scope, ids).toBsonDocument().toJson)
    assert(filter.findValue("parent_asin").asText() == "DEMO")
    assert(filter.findValue("feature_normalized").asText() == "battery")
    assert(filter.findValue("feedback_type").asText() == "feature")
    val in = filter.findValue("feedback_id").path("$in")
    assert(in.elements().asScala.map(_.asText()).toVector == Vector("late-drain", "new-charge"))
    assert(filter.findValue("event_timestamp") == null)

    // Exercise an existing issue update and a separate new issue in the same response.
    val old = drain.copy(feedbackId = "old-evidence")
    val result = run(fixture(Vector(charging, old, drain), ids) { data =>
      assertContext(data)
      assert(idsIn(data) == Vector("F1", "F2"))
      reply(response())
    }, ids).toOption.get
    assert(result.submittedFeedbackIds == Vector("new-charge", "late-drain"))
    assert(result.output.existingIssues == Vector(ExistingIssueUpdate("issue-1", Vector("late-drain"))))
    assert(result.output.newIssues == Vector(NewIssue("Charging failure", "The battery stopped charging.", Vector("new-charge"))))
    assert(result.input.previous.issues == previous.issues) // issue-2 was omitted, not removed.

    // A praise-only batch can retain an earlier negative finding without adding issue updates.
    val positiveIds = Set(positive.feedbackId)
    val praised = run(fixture(Vector(positive), positiveIds) { data =>
      assertContext(data)
      assert(idsIn(data) == Vector("F1"))
      val value = response().put("positive_summary", "New feedback still praises all-day battery life.")
        .put("negative_summary", previous.negativeSummary)
      value.putArray("existing_issues")
      value.putArray("new_issues")
      reply(value)
    }, positiveIds).toOption.get
    assert(praised.output.existingIssues.isEmpty && praised.output.newIssues.isEmpty)
    assert(praised.output.negativeSummary == previous.negativeSummary)

    // Invalid, empty, or over-budget inputs must stop before the provider call.
    val mustNotCall: JsonNode => Either[LlmClient.Error, Completion] =
      _ => throw new AssertionError("This case must not call the LLM")
    val empty = new ReportGenerator(_ => throw new AssertionError("Unexpected initial read"),
      (_, _) => throw new AssertionError("Empty batch must not read the repository"),
      (_, _, _, _) => throw new AssertionError("Empty batch must not call the LLM"), model)
    assert(run(empty, Set.empty) == Left(EmptyFeedback))
    assert(run(empty, Set(" ")) == Left(InvalidFeedbackBatch))
    assert(run(empty, (1 to 1001).map(_.toString).toSet) == Left(InvalidFeedbackBatch))
    assert(run(fixture(Vector.empty, ids)(mustNotCall), ids) == Left(EmptyFeedback))
    val oversized = previous.copy(issues = previous.issues :+
      ExistingIssue("large", "Large context", "x" * MaxRequestBytes))
    assert(run(fixture(Vector(drain), ids)(mustNotCall), ids, oversized) == Left(PreviousContextBudgetExceeded))
    val hugeEvidence = drain.copy(text = Opinion("x" * MaxRequestBytes))
    assert(run(fixture(Vector(hugeEvidence), ids)(mustNotCall), ids) == Left(RequestBudgetExceeded))

    // Force trimming and verify that the returned IDs match the evidence sent.
    val more = (1 to 60).map(n => FeedbackEvidence(s"extra-$n", Opinion("ÿ" * 320), Positive)).toVector
    val batch = Vector(charging, drain) ++ more
    val batchIds = batch.map(_.feedbackId).toSet
    val trimmed = run(fixture(batch, batchIds) { data =>
      assertContext(data)
      assert(idsIn(data) == Vector.tabulate(idsIn(data).size)(index => s"F${index + 1}"))
      assert(idsIn(data).size < batch.size)
      reply(response())
    }, batchIds).toOption.get
    assert(trimmed.submittedFeedbackIds == batch.map(_.feedbackId).take(trimmed.input.evidence.size))
    assert(trimmed.submittedFeedbackIds.size < batchIds.size)

    // Reject stale or unknown references while preserving the distinction from provider errors.
    def invalid(change: ObjectNode => Unit, expected: String): Unit = {
      val value = response()
      change(value)
      val failure = run(fixture(Vector(drain, charging), ids)(_ => reply(value)), ids)
      assert(failure.left.toOption.exists {
        case InvalidReport(reason) => reason.contains(expected)
        case _ => false
      })
    }
    invalid(_.path("existing_issues").path(0).asInstanceOf[ObjectNode].putArray("evidence_ids").add("old-evidence"),
      "unknown feedback ID")
    invalid(_.path("existing_issues").path(0).asInstanceOf[ObjectNode].put("issue_id", "unknown"),
      "unknown existing issue ID")
    invalid(_.path("new_issues").path(0).asInstanceOf[ObjectNode].put("name", " overnight  DRAIN "),
      "repeats the name of an existing issue")
    invalid(_.path("existing_issues").path(0).asInstanceOf[ObjectNode].putArray("evidence_ids"),
      "must contain supporting evidence")
    val trimmedReference = response()
    trimmedReference.path("new_issues").path(0).asInstanceOf[ObjectNode].putArray("evidence_ids").add(more.last.feedbackId)
    assert(run(fixture(batch, batchIds)(_ => reply(trimmedReference)), batchIds).left.toOption.exists {
      case InvalidReport(reason) => reason.contains("unknown feedback ID")
      case _ => false
    })
    assert(run(fixture(Vector(drain, charging), ids)(_ => Left(LlmClient.TimedOut)), ids) ==
      Left(ApiFailure(LlmClient.TimedOut)))
    println("PASS incremental report generation, explicit feedback IDs, context budget, and validation regressions")
  }
}
