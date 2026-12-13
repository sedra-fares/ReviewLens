package reviewlens.llm

import java.util.Locale
import com.fasterxml.jackson.databind.JsonNode
import reviewlens.llm.LlmModels._
import reviewlens.llm.LlmModels.ReportOutput._
import scala.jdk.CollectionConverters._

object ReportValidator {
  def validate(response: JsonNode, input: ReportInput, omitKnownRepeats: Boolean = false): Either[String, ReportOutput] = {
    if (!fields(response, positiveSummaryField, negativeSummaryField, newIssuesField, recommendationsField))
      return Left("Report must contain exactly the four required fields")
    val positive = response.path(positiveSummaryField)
    val negative = response.path(negativeSummaryField)
    if (!positive.isTextual || !negative.isTextual) return Left("Summaries must be strings")

    val issues = response.path(newIssuesField)
    if (!issues.isArray) return Left("new_issues must be an array")
    val items = issues.elements().asScala.toVector
    if (!items.forall(item => fields(item, nameField, descriptionField) &&
        nonblank(item.path(nameField)) && nonblank(item.path(descriptionField))))
      return Left("Each new issue requires a nonblank name and description")
    val names = items.map(item => normalize(item.path(nameField).textValue()))
    val known = input.existingIssues.iterator.map(issue => normalize(issue.name)).toSet
    val deduplicate = omitKnownRepeats && input.scope.isInstanceOf[ProductScope]
    if ((!deduplicate && names.distinct.size != names.size) || (!omitKnownRepeats && names.exists(known)))
      return Left("New issue names must be distinct from one another and known issues")

    val recommendations = response.path(recommendationsField)
    if (!recommendations.isArray || recommendations.size() < 1 || recommendations.size() > 2 ||
        !recommendations.elements().asScala.forall(nonblank))
      return Left("Report requires one or two nonblank recommendations")

    val namedItems = items.zip(names)
    val uniqueItems = if (deduplicate) namedItems.distinctBy(_._2) else namedItems
    Right(ReportOutput(positive.textValue(), negative.textValue(), uniqueItems.collect {
      case (item, normalized) if !known(normalized) =>
        NewIssue(item.path(nameField).textValue(), item.path(descriptionField).textValue())
    },
      recommendations.elements().asScala.map(_.textValue()).toVector))
  }

  private def fields(node: JsonNode, expected: String*): Boolean =
    node != null && node.isObject && node.fieldNames().asScala.toSet == expected.toSet

  private def nonblank(node: JsonNode): Boolean = node.isTextual && !node.textValue().isBlank

  private def normalize(name: String): String = name.strip().replaceAll("(?U)\\s+", " ").toLowerCase(Locale.ROOT)
}
