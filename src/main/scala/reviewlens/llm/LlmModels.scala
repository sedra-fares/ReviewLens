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

  final case class ProductScope(parentAsin: String) extends ReportScope {
    require(!parentAsin.isBlank, "A product report needs a product")
  }

  sealed abstract class Sentiment(val label: String)
  case object Positive extends Sentiment("positive")
  case object Negative extends Sentiment("negative")
  case object Neutral extends Sentiment("neutral")

  /** Use a relevant, redacted excerpt or opinion. Review and customer IDs are not part of this model. */
  final case class FeedbackEvidence(feedbackId: String, text: String, sentiment: Sentiment, feature: Option[String] = None) {
    require(!feedbackId.isBlank && !text.isBlank, "Feedback evidence needs an ID and text")
  }

  /** Caller-supplied exact counts for the report scope and period, independent of the evidence sample. */
  final case class ReportStatistics(positiveCount: Long, negativeCount: Long, neutralCount: Long) {
    def total: Long = Math.addExact(Math.addExact(positiveCount, negativeCount), neutralCount)
    def +(other: ReportStatistics): ReportStatistics = ReportStatistics(
      Math.addExact(positiveCount, other.positiveCount), Math.addExact(negativeCount, other.negativeCount),
      Math.addExact(neutralCount, other.neutralCount))
    require(positiveCount >= 0 && negativeCount >= 0 && neutralCount >= 0, "Feedback counts must be nonnegative")
  }

  final case class ProductStatistics(total: ReportStatistics, general: ReportStatistics,
                                     features: Vector[(String, ReportStatistics)]) {
    def frequent: Vector[(String, ReportStatistics)] =
      features.sortBy { case (name, stats) => (-stats.total, name) }
    def negative: Vector[(String, ReportStatistics)] =
      features.filter(_._2.negativeCount > 0).sortBy { case (name, stats) => (-stats.negativeCount, name) }
  }

  final case class ProductSnapshot(statistics: ProductStatistics, feedbackIds: Set[String])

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
    def snapshot: Option[ProductSnapshot]
  }
  final case class InitialReport(scope: ReportScope, statistics: ReportStatistics,
                                 evidence: Vector[FeedbackEvidence], snapshot: Option[ProductSnapshot] = None) extends ReportInput {
    require(evidence.map(_.feedbackId).distinct.size == evidence.size, "Feedback IDs must be unique")
    override val existingIssues: Vector[ExistingIssue] = Vector.empty
  }
  final case class IncrementalReport(scope: ReportScope, statistics: ReportStatistics,
                                     evidence: Vector[FeedbackEvidence], previous: PreviousReportContext,
                                     snapshot: Option[ProductSnapshot] = None) extends ReportInput {
    require(evidence.map(_.feedbackId).distinct.size == evidence.size, "Feedback IDs must be unique")
    override def existingIssues: Vector[ExistingIssue] = previous.issues
  }

  final case class NewIssue(name: String, description: String)
  final case class ReportOutput(positiveSummary: String, negativeSummary: String,
                                newIssues: Vector[NewIssue], recommendations: Vector[String])

  object ReportOutput {
    private[llm] val positiveSummaryField = "positive_summary"
    private[llm] val negativeSummaryField = "negative_summary"
    private[llm] val newIssuesField = "new_issues"
    private[llm] val recommendationsField = "recommendations"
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
        newIssuesField -> arrayOf(objectOf(nameField -> stringType, descriptionField -> stringType)),
        recommendationsField -> arrayOf(stringType.put("minLength", 1)).put("minItems", 1).put("maxItems", 2))
    }
  }
}
