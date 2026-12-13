package reviewlens.llm

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import reviewlens.llm.LlmModels._

object ReportTest {
  def main(args: Array[String]): Unit = {
    val mapper = new ObjectMapper
    val feature = ProductScope("private-product-id")
    val stats = ReportStatistics(10, 1, 0)
    val feedback = Vector(FeedbackEvidence("private-feedback-id", "Stops charging.", Negative, Some("battery")))
    val snapshot = ProductSnapshot(ProductStatistics(stats, ReportStatistics(0, 0, 0), Vector("battery" -> stats)), Set("private-feedback-id"))
    val initial = InitialReport(feature, stats, feedback, Some(snapshot))
    val previous = PreviousReportContext("Lasts all day.", "Overnight drain.", Vector("Test standby drain across several devices."),
      Vector(ExistingIssue("private-issue-id", "Overnight drain", "Battery drains while idle.")))
    val increment = IncrementalReport(feature, stats, feedback, previous, Some(snapshot))
    val schema = ReportOutput.schema
    val fields = schema.path("properties")
    assert(fields.size() == 4 && !schema.path("additionalProperties").asBoolean())
    assert(fields.path("recommendations").path("minItems").asInt() == 1)
    assert(fields.path("recommendations").path("maxItems").asInt() == 2)
    for (input <- Vector(initial, increment)) {
      val messages = ReportPromptBuilder.build(input)
      assert(messages.head.content.contains("concise cumulative summaries"))
      assert(messages.head.content.contains("Use each issue name only once"))
      val payload = mapper.readTree(messages.last.content)
      assert(payload.path("feedback").get(0).path("scope").asText() == "battery")
      assert(payload.path("feedback").get(0).path("text").asText() == "Stops charging.")
      for (secret <- Vector("private-product-id", "private-feedback-id", "private-issue-id", "\"statistics\"", "\"sentiment\""))
        assert(!messages.last.content.contains(secret))
    }
    val update = mapper.readTree(ReportPromptBuilder.build(increment).last.content)
    assert(update.path("previous_report").path("negative_summary").asText() == "Overnight drain.")
    assert(update.path("known_issues").get(0).path("name").asText() == "Overnight drain")
    val general = mapper.readTree(ReportPromptBuilder.build(initial.copy(evidence = feedback.map(_.copy(feature = None)))).last.content)
    assert(general.path("scope").asText() == "overall product" && general.path("feedback").get(0).path("scope").asText() == "general")

    val report = mapper.readTree("""{"positive_summary":"","negative_summary":"Charging stopped.",
      "new_issues":[{"name":"Charging failure","description":"The battery stopped charging."}],
      "recommendations":["Check charging operation across several units."]}""").asInstanceOf[ObjectNode]
    assert(ReportValidator.validate(report, increment).isRight)
    assert(ReportValidator.validate(report.deepCopy().put("existing_issues", ""), increment).isLeft)
    assert(ReportValidator.validate(report.deepCopy().put("positive_summary", 1), increment).isLeft)
    for (items <- Vector(Vector.empty, Vector(" "), Vector("One", "Two", "Three"))) {
      val altered = report.deepCopy()
      val array = altered.putArray("recommendations")
      items.foreach(array.add)
      assert(ReportValidator.validate(altered, increment).isLeft)
    }
    val two = report.deepCopy()
    two.withArray("recommendations").add("Verify charging under ordinary daily use.")
    assert(ReportValidator.validate(two, increment).isRight)
    val duplicate = report.deepCopy()
    duplicate.path("new_issues").get(0).asInstanceOf[ObjectNode].put("name", " overnight  DRAIN ")
    assert(ReportValidator.validate(duplicate, increment).isLeft)
    val repeats = report.deepCopy()
    val issues = repeats.withArray("new_issues")
    issues.addObject().put("name", "Charging failure").put("description", "Exact duplicate name.")
    issues.addObject().put("name", " CHARGING   failure ").put("description", "Case and spacing variant.")
    issues.addObject().put("name", "Overnight drain").put("description", "Known issue.")
    issues.addObject().put("name", " overnight  DRAIN ").put("description", "Repeated known issue.")
    issues.addObject().put("name", "Loose cable").put("description", "The cable disconnects.")
    assert(ReportValidator.validate(repeats, increment, omitKnownRepeats = true).toOption.get.newIssues ==
      Vector(NewIssue("Charging failure", "The battery stopped charging."), NewIssue("Loose cable", "The cable disconnects.")))
    assert(ReportValidator.validate(repeats, initial).isLeft)
    val malformed = repeats.deepCopy()
    malformed.withArray("new_issues").addObject().put("name", "Charging failure")
    assert(ReportValidator.validate(malformed, increment, omitKnownRepeats = true) ==
      Left("Each new issue requires a nonblank name and description"))
    println("PASS dashboard schema, prompt privacy, recommendation cardinality and duplicate issue checks")
  }
}
