package reviewlens.llm

import java.util.Locale
import com.fasterxml.jackson.databind.JsonNode
import reviewlens.llm.LlmModels._
import reviewlens.llm.LlmModels.ReportOutput._
import scala.jdk.CollectionConverters._

object ReportValidator {
  def validate(response: JsonNode, input: ReportInput): Either[String, ReportOutput] = {
    val allowedEvidence = input.evidence.iterator.map(_.feedbackId).toSet
    val allowedIssues = input.existingIssues.iterator.map(_.issueId).toSet
    val existingNames = input.existingIssues.iterator.map(issue => issueName(issue.name)).toSet
    val hasPreviousSummary = input match {
      case IncrementalReport(_, _, _, previous) =>
        !previous.positiveSummary.isBlank || !previous.negativeSummary.isBlank
      case _: InitialReport => false
    }

    def references(node: JsonNode, path: String): Either[String, Vector[String]] =
      array(node, path)((value, at) => string(value, at, nonBlank = true)).flatMap { ids =>
        if (ids.isEmpty) Left(s"$path must contain supporting evidence")
        else if (ids.distinct.size != ids.size) Left(s"$path contains duplicate evidence references")
        else if (!ids.forall(allowedEvidence)) Left(s"$path contains an unknown feedback ID")
        else Right(ids)
      }

    for {
      _ <- fields(response, "report", positiveSummaryField, negativeSummaryField,
        existingIssuesField, newIssuesField, recommendationsField)
      positive <- string(response.path(positiveSummaryField), positiveSummaryField)
      negative <- string(response.path(negativeSummaryField), negativeSummaryField)
      existing <- array(response.path(existingIssuesField), existingIssuesField) { (node, path) =>
        for {
          _ <- fields(node, path, issueIdField, evidenceIdsField)
          id <- string(node.path(issueIdField), s"$path.$issueIdField", nonBlank = true)
          _ <- Either.cond(allowedIssues(id), (), s"$path contains an unknown existing issue ID")
          ids <- references(node.path(evidenceIdsField), s"$path.$evidenceIdsField")
        } yield ExistingIssueUpdate(id, ids)
      }
      _ <- Either.cond(existing.map(_.issueId).distinct.size == existing.size, (),
        "existing_issues contains duplicate issue IDs")
      fresh <- array(response.path(newIssuesField), newIssuesField) { (node, path) =>
        for {
          _ <- fields(node, path, nameField, descriptionField, evidenceIdsField)
          name <- string(node.path(nameField), s"$path.$nameField", nonBlank = true)
          _ <- Either.cond(!existingNames(issueName(name)), (), s"$path repeats the name of an existing issue")
          description <- string(node.path(descriptionField), s"$path.$descriptionField", nonBlank = true)
          ids <- references(node.path(evidenceIdsField), s"$path.$evidenceIdsField")
        } yield NewIssue(name, description, ids)
      }
      _ <- Either.cond(fresh.map(issue => issueName(issue.name)).distinct.size == fresh.size, (),
        "new_issues contains duplicate issue names")
      recommendations <- array(response.path(recommendationsField), recommendationsField) { (node, path) =>
        string(node, path, nonBlank = true)
      }
      _ <- Either.cond(
        !positive.isBlank || !negative.isBlank || existing.nonEmpty || fresh.nonEmpty || recommendations.nonEmpty ||
          (!hasPreviousSummary && !input.evidence.exists(item => item.sentiment == Positive || item.sentiment == Negative)),
        (), "report is empty despite supplied findings")
    } yield ReportOutput(positive, negative, existing, fresh, recommendations)
  }

  private def fields(node: JsonNode, path: String, required: String*): Either[String, Unit] =
    Either.cond(node != null && node.isObject && node.fieldNames().asScala.toSet == required.toSet,
      (), s"$path must be an object with exactly the required fields")

  private def string(node: JsonNode, path: String, nonBlank: Boolean = false): Either[String, String] =
    if (!node.isTextual) Left(s"$path must be a string")
    else if (nonBlank && node.textValue().isBlank) Left(s"$path must not be blank")
    else Right(node.textValue())

  private def array[A](node: JsonNode, path: String)(
      read: (JsonNode, String) => Either[String, A]): Either[String, Vector[A]] =
    if (!node.isArray) Left(s"$path must be an array")
    else node.elements().asScala.zipWithIndex.foldLeft[Either[String, Vector[A]]](Right(Vector.empty)) {
      case (result, (item, index)) =>
        for {
          items <- result
          value <- read(item, s"$path[$index]")
        } yield items :+ value
    }

  private def issueName(name: String): String =
    name.replaceAll("(?U)\\s+", " ").strip().toLowerCase(Locale.ROOT)
}
