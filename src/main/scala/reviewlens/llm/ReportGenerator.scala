package reviewlens.llm

import java.nio.charset.StandardCharsets.UTF_8
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import scala.jdk.CollectionConverters._
import reviewlens.llm.LlmClient.{Completion, Message, TokenUsage}
import reviewlens.llm.LlmModels._
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.util.control.NonFatal

object ReportGenerator {
  // Separate skipped requests from failures that callers may handle or retry.
  sealed trait Failure
  case object FeedbackUnavailable extends Failure
  case object EmptyFeedback extends Failure
  case object InvalidFeedbackBatch extends Failure
  case object RequestBudgetExceeded extends Failure
  case object PreviousContextBudgetExceeded extends Failure
  final case class ApiFailure(error: LlmClient.Error) extends Failure
  final case class InvalidReport(reason: String) extends Failure

  final case class GeneratedReport[+A <: ReportInput](input: A, output: ReportOutput, usage: Option[TokenUsage]) {
    // Use the final prompt input so trimmed or unusable records never appear in this list.
    def submittedFeedbackIds: Vector[String] = input.evidence.map(_.feedbackId)
  }

  private[llm] val MaxRequestBytes = 5000
  private[llm] val MaxConfiguredRequestBytes = 32768

  private[llm] def requestBudget(env: Map[String, String]): Int =
    env.get("LLM_MAX_REQUEST_BYTES").fold(MaxRequestBytes)(_.trim.toIntOption
      .filter(n => n > 0 && n <= MaxConfiguredRequestBytes)
      .getOrElse(throw new IllegalArgumentException("LLM_MAX_REQUEST_BYTES must be between 1 and 32768")))

  private[llm] val MaxCompletionTokens = 2048

  def apply(repository: FeedbackRepository, client: LlmClient)
           (implicit ec: ExecutionContext): ReportGenerator =
    new ReportGenerator(repository.fetch, repository.fetchUnprocessed, client.complete, client.model, requestBudget(sys.env))
}

final class ReportGenerator private[llm] (
    fetch: ReportScope => Future[Vector[FeedbackEvidence]],
    fetchUnprocessed: (ReportScope, Set[String]) => Future[Vector[FeedbackEvidence]],
    complete: (Seq[Message], String, ObjectNode, Int) => Either[LlmClient.Error, Completion],
    model: String, maxRequestBytes: Int = ReportGenerator.MaxRequestBytes)(implicit ec: ExecutionContext) {
  import ReportGenerator._

  require(maxRequestBytes > 0 && maxRequestBytes <= MaxConfiguredRequestBytes, "Invalid request budget")

  /** Build the first report from a bounded sample of the full scope and caller-supplied statistics. */
  def generate(scope: ReportScope, statistics: ReportStatistics): Future[Either[Failure, GeneratedReport[InitialReport]]] =
    load(fetch(scope)).map(_.flatMap(evidence =>
      submit(evidence, rows => InitialReport(scope, statistics, rows), RequestBudgetExceeded)))

  /** Initial job runs use the same explicit candidate boundary as incremental runs. */
  private[llm] def generateSelected(scope: ReportScope, ids: Set[String], statistics: ReportStatistics) =
    selected(scope, ids)(rows => InitialReport(scope, statistics, rows), RequestBudgetExceeded)

  /** The caller selects these IDs by processing state, independently of review event time. */
  def generateIncremental(scope: ReportScope, unprocessedFeedbackIds: Set[String], statistics: ReportStatistics,
                          previous: PreviousReportContext): Future[Either[Failure, GeneratedReport[IncrementalReport]]] =
    selected(scope, unprocessedFeedbackIds)(rows => IncrementalReport(scope, statistics, rows, previous),
      PreviousContextBudgetExceeded)

  private def selected[A <: ReportInput](scope: ReportScope, unprocessedFeedbackIds: Set[String])
      (build: Vector[FeedbackEvidence] => A, budgetFailure: Failure): Future[Either[Failure, GeneratedReport[A]]] = {
    // Skip empty batches and cap the ID filter before querying MongoDB.
    if (unprocessedFeedbackIds.isEmpty) Future.successful(Left(EmptyFeedback))
    else if (unprocessedFeedbackIds.size > FeedbackRepository.MaxEvidence || unprocessedFeedbackIds.exists(_.isBlank))
      Future.successful(Left(InvalidFeedbackBatch))
    else load(fetchUnprocessed(scope, unprocessedFeedbackIds)).map(_.flatMap { evidence =>
      // Keep the submitted evidence within the caller's explicit batch.
      submit(evidence.filter(row => unprocessedFeedbackIds(row.feedbackId)),
        build, budgetFailure)
    })
  }

  // Convert repository errors separately from the provider and response validation errors.
  private def load(read: => Future[Vector[FeedbackEvidence]]): Future[Either[Failure, Vector[FeedbackEvidence]]] =
    Future.unit.flatMap(_ => read)
      .map[Either[Failure, Vector[FeedbackEvidence]]](Right(_))
      .recover { case NonFatal(_) => Left(FeedbackUnavailable) }

  private def submit[A <: ReportInput](evidence: Vector[FeedbackEvidence], inputFor: Vector[FeedbackEvidence] => A,
                                       contextFailure: Failure): Either[Failure, GeneratedReport[A]] = {
    // Keep the first occurrence of each ID and preserve the repository's priority order.
    val rows = evidence.distinctBy(_.feedbackId)
    if (rows.isEmpty) return Left(EmptyFeedback)

    // Measure the actual wire payload, including JSON escaping, the schema and prior context.
    val schema = ReportOutput.schema
    def fits(size: Int): Boolean = {
      val messages = ReportPromptBuilder.build(compact(inputFor(rows.take(size))))
      LlmClient.requestBody(model, messages, ReportOutput.schemaName, schema, MaxCompletionTokens)
        .getBytes(UTF_8).length <= maxRequestBytes
    }
    // Check whether the required context fits even before adding evidence.
    if (!fits(0)) return Left(contextFailure)

    // Repository ordering prioritizes both polarities. Context stays intact for every candidate.
    // Binary search for the longest prefix that fits without dropping any required context.
    var low = 0
    var high = rows.size
    while (low < high) {
      val mid = low + (high - low + 1) / 2
      if (fits(mid)) low = mid else high = mid - 1
    }
    if (low == 0) Left(RequestBudgetExceeded)
    else {
      val input = inputFor(rows.take(low))
      val messages = ReportPromptBuilder.build(compact(input))
      // Make one request and validate citations against the exact input sent.
      blocking(complete(messages, ReportOutput.schemaName, schema, MaxCompletionTokens))
        .left.map(ApiFailure(_)).flatMap { reply =>
          restore(reply.content, input).flatMap(ReportValidator.validate(_, input)).left.map(InvalidReport(_))
            .map(GeneratedReport(input, _, reply.usage))
        }
    }
  }
  private def feedbackRef(index: Int): String = s"F${index + 1}"
  private def issueRef(index: Int): String = s"I${index + 1}"

  // Assign references after ordering and trimming so they identify only evidence in this request.
  private def compact(input: ReportInput): ReportInput = {
    val evidence = input.evidence.zipWithIndex.map { case (row, index) =>
      row.copy(feedbackId = feedbackRef(index))
    }
    input match {
      case first: InitialReport => first.copy(evidence = evidence)
      case next: IncrementalReport =>
        val issues = next.previous.issues.zipWithIndex.map { case (issue, index) =>
          issue.copy(issueId = issueRef(index))
        }
        next.copy(evidence = evidence, previous = next.previous.copy(issues = issues))
    }
  }

  // Keep the provider response intact. Malformed fields retain their shape for the validator.
  private def restore(response: ObjectNode, input: ReportInput): Either[String, ObjectNode] = {
    val feedback = input.evidence.zipWithIndex.map { case (row, index) => feedbackRef(index) -> row.feedbackId }.toMap
    val issues = input.existingIssues.zipWithIndex.map { case (issue, index) => issueRef(index) -> issue.issueId }.toMap
    val restored = response.deepCopy()
    val existing = restored.path("existing_issues").elements().asScala.collect { case issue: ObjectNode => issue }.toVector
    val fresh = restored.path("new_issues").elements().asScala.collect { case issue: ObjectNode => issue }.toVector
    for (issue <- existing if issue.path("issue_id").isTextual) {
      issues.get(issue.path("issue_id").textValue()) match {
        case Some(id) => issue.put("issue_id", id)
        case None => return Left("unknown existing issue ID reference")
      }
    }
    for (issue <- existing ++ fresh; refs <- Option(issue.get("evidence_ids")).collect { case a: ArrayNode => a };
         index <- 0 until refs.size() if refs.get(index).isTextual) {
      feedback.get(refs.get(index).textValue()) match {
        case Some(id) => refs.set(index, refs.textNode(id))
        case None => return Left("unknown feedback ID reference")
      }
    }
    Right(restored)
  }

}
