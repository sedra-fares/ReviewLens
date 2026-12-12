package reviewlens.llm

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import reviewlens.llm.LlmClient.Message

/** Opt-in live smoke test. Use a Groq Free Plan key and run this entry point once. */
object LlmSmokeTest {
  def main(args: Array[String]): Unit = {
    val config = LlmConfig.fromEnvironment()
    require(config.baseUrl.toASCIIString.stripSuffix("/") == LlmConfig.DefaultBaseUrl &&
      config.model == LlmConfig.DefaultModel, "Smoke test requires the configured Groq endpoint and GPT-OSS 20B")
    val schema = new ObjectMapper().readTree(
      """{"type":"object","properties":{"product":{"type":"string"},
        |"feature":{"type":"string"},"sentiment":{"type":"string","enum":["positive","negative","neutral"]},
        |"summary":{"type":"string"}},"required":["product","feature","sentiment","summary"],
        |"additionalProperties":false}""".stripMargin).asInstanceOf[ObjectNode]
    val messages = Seq(Message("system", "Summarize the supplied product feedback in one short sentence. Keep the given product, feature, and sentiment values."),
      Message("user", "Synthetic product: Demo Headphones. Feature: battery life. Sentiment: positive. Opinion: the battery lasted through a full workday."))
    new LlmClient(config).complete(messages, "feature_feedback", schema, maxCompletionTokens = 512) match {
      case Right(result) =>
        val fields = Seq("product", "feature", "sentiment", "summary")
        require(result.content.size() == fields.size && fields.forall(result.content.path(_).isTextual),
          "Groq smoke reply failed the expected shape")
        require(result.content.path("product").asText() == "Demo Headphones" &&
          result.content.path("feature").asText() == "battery life" &&
          result.content.path("sentiment").asText() == "positive" &&
          result.content.path("summary").asText().trim.nonEmpty, "Groq smoke reply failed the expected values")
        println(s"PASS Groq strict response fields: ${fields.mkString(", ")} (all strings)")
        result.usage match {
          case Some(usage) =>
            def show(value: Option[Long]): String = value.fold("unavailable")(_.toString)
            println(s"Groq usage: prompt=${show(usage.promptTokens)}, completion=${show(usage.completionTokens)}, total=${show(usage.totalTokens)}")
          case None => println("Groq usage: unavailable")
        }
      case Left(error) => throw new IllegalStateException(s"Groq smoke test failed: $error")
    }
  }
}
