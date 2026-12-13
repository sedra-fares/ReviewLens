package reviewlens.llm

import java.nio.charset.StandardCharsets.UTF_8
import com.fasterxml.jackson.databind.node.ObjectNode
import reviewlens.llm.LlmClient.{Completion, InferenceTimings, Message, TokenUsage}
import reviewlens.llm.LlmModels._
import scala.concurrent.blocking

object ReportGenerator {
  // Separate skipped requests from failures that callers may handle or retry.
  sealed trait Failure
  case object EmptyFeedback extends Failure
  case object RequestBudgetExceeded extends Failure
  case object PreviousContextBudgetExceeded extends Failure
  final case class ApiFailure(error: LlmClient.Error) extends Failure
  final case class InvalidReport(reason: String, batchNumber: Int) extends Failure

  final case class GeneratedReport[+A <: ReportInput](input: A, output: ReportOutput, usage: Option[TokenUsage],
      timings: Option[InferenceTimings] = None) {
    // Use the final prompt input so trimmed or unusable records never appear in this list.
    def submittedFeedbackIds: Vector[String] = input.evidence.map(_.feedbackId)
  }

  // Recognize standalone absence statements. Leave substantive summaries to the model.
  private val noComplaints = """(?i)^no\s+(?:new\s+)?(?:(?:concrete|negative|significant|reported)\s+)*(?:complaints?|issues?|problems?|concerns?|negative feedback)(?:\s+(?:was|were))?(?:\s+(?:found|reported|identified|noted|observed|detected))?(?:\s+(?:in|from)\s+(?:(?:the|this)\s+)?(?:(?:current|new|supplied)\s+)?(?:feedback|batch))?[.!]?$""".r

  private[llm] val MaxRequestBytes = 5000
  private[llm] val MaxConfiguredRequestBytes = 32768

  private[llm] def requestBudget(env: Map[String, String]): Int =
    env.get("LLM_MAX_REQUEST_BYTES").fold(MaxRequestBytes)(_.trim.toIntOption
      .filter(n => n > 0 && n <= MaxConfiguredRequestBytes)
      .getOrElse(throw new IllegalArgumentException("LLM_MAX_REQUEST_BYTES must be between 1 and 32768")))

  def apply(client: LlmClient): ReportGenerator =
    new ReportGenerator(client.complete, client.model, requestBudget(sys.env), client.contextSize)
}

final class ReportGenerator private[llm] (
    complete: (Seq[Message], ObjectNode) => Either[LlmClient.Error, Completion],
    model: String, maxRequestBytes: Int = ReportGenerator.MaxRequestBytes,
    contextSize: Int = LlmConfig.DefaultContextSize) {
  import ReportGenerator._

  require(maxRequestBytes > 0 && maxRequestBytes <= MaxConfiguredRequestBytes, "Invalid request budget")

  /** Fold a fixed sample into one publishable version. Failed batches yield no persistable result. */
  private[llm] def generateProduct(scope: ProductScope, snapshot: ProductSnapshot, sample: Vector[FeedbackEvidence],
                                   previous: Option[PreviousReportContext], batchSize: Int = 10,
                                   onBatch: GeneratedReport[ReportInput] => Unit = _ => ()): Either[Failure, GeneratedReport[ReportInput]] = {
    require(batchSize >= 1 && batchSize <= 10, "Invalid product batch size")
    if (sample.isEmpty) return Left(EmptyFeedback)
    require(sample.size <= 100 && sample.map(_.feedbackId).distinct.size == sample.size &&
      sample.forall(row => snapshot.feedbackIds(row.feedbackId)), "Invalid selected product evidence")

    def input(rows: Vector[FeedbackEvidence], prior: Option[PreviousReportContext]): ReportInput = prior match {
      case None => InitialReport(scope, snapshot.statistics.total, rows, Some(snapshot))
      case Some(context) => IncrementalReport(scope, snapshot.statistics.total, rows, context, Some(snapshot))
    }

    @scala.annotation.tailrec
    def next(offset: Int, prior: Option[PreviousReportContext], issues: Vector[NewIssue],
             batchNumber: Int): Either[Failure, GeneratedReport[ReportInput]] = {
      val budgetFailure = if (prior.isDefined) PreviousContextBudgetExceeded else RequestBudgetExceeded
      submit(sample.slice(offset, offset + batchSize), rows => input(rows, prior), budgetFailure, batchNumber) match {
        case Left(error) => Left(error)
        case Right(batch) =>
          onBatch(batch)
          val negative = batch.output.negativeSummary
          val established = prior.map(_.negativeSummary).filterNot(text => text.isBlank || noComplaints.matches(text.trim))
          val unresolved = prior.toVector.flatMap(_.issues.map(_.description)) ++ batch.output.newIssues.map(_.description)
          val cumulativeNegative =
            if (negative.isBlank || noComplaints.matches(negative.trim))
              established.orElse(unresolved.headOption).getOrElse(negative)
            else negative
          val output = batch.output.copy(
            positiveSummary = if (batch.output.positiveSummary.isBlank) prior.fold("")(_.positiveSummary) else batch.output.positiveSummary,
            negativeSummary = cumulativeNegative)
          val accumulated = issues ++ output.newIssues
          val consumed = offset + batch.input.evidence.size
          if (consumed == sample.size)
            Right(GeneratedReport(input(sample, previous), output.copy(newIssues = accumulated), batch.usage, batch.timings))
          else {
            val known = previous.toVector.flatMap(_.issues) ++ accumulated.zipWithIndex.map { case (issue, index) =>
              ExistingIssue(s"in-memory-batch-$index", issue.name, issue.description)
            }
            next(consumed, Some(PreviousReportContext(output.positiveSummary, output.negativeSummary,
              output.recommendations, known)), accumulated, batchNumber + 1)
          }
      }
    }
    next(0, previous, Vector.empty, 1)
  }

  // generateProduct checks uniqueness and passes a nonempty, ordered slice of the sample.
  private def submit(rows: Vector[FeedbackEvidence], inputFor: Vector[FeedbackEvidence] => ReportInput,
                     contextFailure: Failure, batchNumber: Int): Either[Failure, GeneratedReport[ReportInput]] = {

    // Measure the actual wire payload, including JSON escaping, the schema and prior context.
    val schema = ReportOutput.schema
    def fits(size: Int): Boolean = {
      val messages = ReportPromptBuilder.build(inputFor(rows.take(size)))
      // Qwen uses byte-level BPE. Budget one token per message byte plus template and completion space.
      val messageBytes = messages.map(_.content.getBytes(UTF_8).length.toLong).sum
      val contextFits = messageBytes + LlmClient.ChatTemplateReserve + LlmClient.CompletionTokens <= contextSize
      LlmClient.requestBody(model, messages, schema, contextSize).getBytes(UTF_8).length <= maxRequestBytes && contextFits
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
      // Keep the full application input for validation and persistence.
      blocking(complete(messages, schema))
        .left.map(ApiFailure(_)).flatMap { reply =>
          ReportValidator.validate(reply.content, input, omitKnownRepeats = true).left.map(InvalidReport(_, batchNumber))
            .map(GeneratedReport(input, _, reply.usage, reply.timings))
        }
    }
  }
}
