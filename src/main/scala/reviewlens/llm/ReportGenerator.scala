package reviewlens.llm

import java.nio.charset.StandardCharsets.UTF_8
import com.fasterxml.jackson.databind.node.ObjectNode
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
  private[llm] val MaxCompletionTokens = 2048

  def apply(repository: FeedbackRepository, client: LlmClient)
           (implicit ec: ExecutionContext): ReportGenerator =
    new ReportGenerator(repository.fetch, repository.fetchUnprocessed, client.complete, client.model)
}

final class ReportGenerator private[llm] (
    fetch: ReportScope => Future[Vector[FeedbackEvidence]],
    fetchUnprocessed: (ReportScope, Set[String]) => Future[Vector[FeedbackEvidence]],
    complete: (Seq[Message], String, ObjectNode, Int) => Either[LlmClient.Error, Completion],
    model: String)(implicit ec: ExecutionContext) {
  import ReportGenerator._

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
      val messages = ReportPromptBuilder.build(inputFor(rows.take(size)))
      LlmClient.requestBody(model, messages, ReportOutput.schemaName, schema, MaxCompletionTokens)
        .getBytes(UTF_8).length <= MaxRequestBytes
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
      val messages = ReportPromptBuilder.build(input)
      // Make one request and validate citations against the exact input sent.
      blocking(complete(messages, ReportOutput.schemaName, schema, MaxCompletionTokens))
        .left.map(ApiFailure(_)).flatMap { reply =>
          ReportValidator.validate(reply.content, input).left.map(InvalidReport(_))
            .map(GeneratedReport(input, _, reply.usage))
        }
    }
  }
}
