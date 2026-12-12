package reviewlens.llm

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{JsonNodeFactory, ObjectNode}

object LlmModels {
  sealed trait ReportScope {
    def parentAsin: String
  }
  final case class FeatureScope(parentAsin: String, featureNormalized: String) extends ReportScope {
    require(!parentAsin.isBlank && !featureNormalized.isBlank, "A feature report needs a product and normalized feature")
  }
  final case class GeneralScope(parentAsin: String) extends ReportScope {
    require(!parentAsin.isBlank, "A general report needs a product")
  }

  sealed abstract class Sentiment(val label: String)
  case object Positive extends Sentiment("positive")
  case object Negative extends Sentiment("negative")
  case object Neutral extends Sentiment("neutral")

  sealed trait EvidenceText { def value: String }
  final case class Opinion(value: String) extends EvidenceText
  final case class SourceExcerpt(value: String) extends EvidenceText

  /** Use a relevant, redacted excerpt or opinion. Review and customer IDs are not part of this model. */
  final case class FeedbackEvidence(feedbackId: String, text: EvidenceText, sentiment: Sentiment) {
    require(!feedbackId.isBlank && !text.value.isBlank, "Feedback evidence needs an ID and text")
  }

  /** Caller-supplied exact counts for the report scope and period, independent of the evidence sample. */
  final case class ReportStatistics(positiveCount: Long, negativeCount: Long, neutralCount: Long) {
    require(positiveCount >= 0 && negativeCount >= 0 && neutralCount >= 0, "Feedback counts must be nonnegative")
  }

  final case class ExistingIssue(issueId: String, name: String, description: String) {
    require(!issueId.isBlank && !name.isBlank && !description.isBlank, "An existing issue needs an ID, name, and description")
  }
  final case class PreviousReportContext(positiveSummary: String, negativeSummary: String,
                                         recommendations: Vector[String], issues: Vector[ExistingIssue]) {
    require(issues.map(_.issueId).distinct.size == issues.size, "Existing issue IDs must be unique")
  }

  sealed trait ReportInput {
    def scope: ReportScope
    def statistics: ReportStatistics
    def evidence: Vector[FeedbackEvidence]
    def existingIssues: Vector[ExistingIssue]
  }
  final case class InitialReport(scope: ReportScope, statistics: ReportStatistics,
                                 evidence: Vector[FeedbackEvidence]) extends ReportInput {
    require(evidence.map(_.feedbackId).distinct.size == evidence.size, "Feedback IDs must be unique")
    override val existingIssues: Vector[ExistingIssue] = Vector.empty
  }
  final case class IncrementalReport(scope: ReportScope, statistics: ReportStatistics,
                                     evidence: Vector[FeedbackEvidence], previous: PreviousReportContext) extends ReportInput {
    require(evidence.map(_.feedbackId).distinct.size == evidence.size, "Feedback IDs must be unique")
    override def existingIssues: Vector[ExistingIssue] = previous.issues
  }

  final case class ExistingIssueUpdate(issueId: String, evidenceIds: Vector[String])
  final case class NewIssue(name: String, description: String, evidenceIds: Vector[String])
  final case class ReportOutput(positiveSummary: String, negativeSummary: String,
                                existingIssues: Vector[ExistingIssueUpdate], newIssues: Vector[NewIssue],
                                recommendations: Vector[String])

  object ReportOutput {
    val schemaName = "reviewlens_report"

    private[llm] val positiveSummaryField = "positive_summary"
    private[llm] val negativeSummaryField = "negative_summary"
    private[llm] val existingIssuesField = "existing_issues"
    private[llm] val newIssuesField = "new_issues"
    private[llm] val recommendationsField = "recommendations"
    private[llm] val issueIdField = "issue_id"
    private[llm] val evidenceIdsField = "evidence_ids"
    private[llm] val nameField = "name"
    private[llm] val descriptionField = "description"

    def schema: ObjectNode = {
      val factory = JsonNodeFactory.instance
      def stringType: ObjectNode = factory.objectNode().put("type", "string")
      def arrayOf(items: JsonNode): ObjectNode =
        factory.objectNode().put("type", "array").set[ObjectNode]("items", items)
      def objectOf(fields: (String, JsonNode)*): ObjectNode = {
        val node = factory.objectNode().put("type", "object").put("additionalProperties", false)
        val properties = node.putObject("properties")
        val required = node.putArray("required")
        fields.foreach { case (name, value) =>
          properties.set[JsonNode](name, value)
          required.add(name)
        }
        node
      }

      objectOf(
        positiveSummaryField -> stringType,
        negativeSummaryField -> stringType,
        existingIssuesField -> arrayOf(objectOf(issueIdField -> stringType,
          evidenceIdsField -> arrayOf(stringType).put("minItems", 1))),
        newIssuesField -> arrayOf(objectOf(nameField -> stringType, descriptionField -> stringType,
          evidenceIdsField -> arrayOf(stringType).put("minItems", 1))),
        recommendationsField -> arrayOf(stringType))
    }
  }
}
