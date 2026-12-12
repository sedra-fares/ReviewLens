package reviewlens.llm

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.sun.net.httpserver.HttpServer
import reviewlens.llm.LlmClient._
import scala.util.Try

/** Local HTTP fixtures. Run with Test / runMain reviewlens.llm.LlmClientTest. */
object LlmClientTest {
  private val mapper = new ObjectMapper()
  private val fakeKey = "mock-token"
  private val schema = mapper.readTree(
    """{"type":"object","properties":{"feature":{"type":"string"}},
      |"required":["feature"],"additionalProperties":false}""".stripMargin).asInstanceOf[ObjectNode]
  private val messages = Seq(Message("user", "Summarize this synthetic feature."))

  private def response(content: String, finish: String = "stop"): ObjectNode = {
    val body = mapper.createObjectNode()
    body.putArray("choices").addObject().put("finish_reason", finish)
      .putObject("message").put("content", content)
    body
  }

  private def withResponse(status: Int, payload: String, retryAfter: Option[String] = None,
                           slowBody: Boolean = false)(check: Either[Error, Completion] => Unit): Unit = {
    val requests = new AtomicInteger()
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/openai/v1/chat/completions", exchange => {
      try {
        val request = mapper.readTree(exchange.getRequestBody)
        val format = request.path("response_format")
        val jsonSchema = format.path("json_schema")
        val matches = exchange.getRequestMethod == "POST" &&
          exchange.getRequestURI.getPath == "/openai/v1/chat/completions" &&
          exchange.getRequestHeaders.getFirst("Authorization") == s"Bearer $fakeKey" &&
          exchange.getRequestHeaders.getFirst("Content-Type") == "application/json" &&
          request.path("model").asText() == LlmConfig.DefaultModel &&
          request.path("max_completion_tokens").asInt() == 128 &&
          request.path("messages").path(0).path("content").asText() == messages.head.content &&
          request.path("messages").path(0).path("role").asText() == "user" &&
          format.path("type").asText() == "json_schema" &&
          jsonSchema.path("name").asText() == "feature_feedback" &&
          jsonSchema.path("strict").asBoolean() && jsonSchema.path("schema") == schema
        if (matches) requests.incrementAndGet()
        retryAfter.foreach(exchange.getResponseHeaders.set("Retry-After", _))
        exchange.getResponseHeaders.set("Location", "/unexpected-redirect")
        val bytes = payload.getBytes(UTF_8)
        exchange.sendResponseHeaders(if (matches) status else 400, bytes.length)
        if (slowBody) Thread.sleep(2000)
        exchange.getResponseBody.write(bytes)
      } catch {
        case _: java.io.IOException if slowBody => () // The client cancels the slow response.
      } finally exchange.close()
    })
    server.start()
    try {
      val config = LlmConfig.fromEnvironment(Map(
        "LLM_API_KEY" -> fakeKey,
        "LLM_BASE_URL" -> s"http://127.0.0.1:${server.getAddress.getPort}/openai/v1/",
        "LLM_TIMEOUT_SECONDS" -> (if (slowBody) "1" else "5")))
      check(new LlmClient(config).complete(messages, "feature_feedback", schema, 128))
      assert(requests.get() == 1)
    } finally server.stop(0)
  }

  def main(args: Array[String]): Unit = {
    val valid = Map("LLM_API_KEY" -> fakeKey)
    val defaults = LlmConfig.fromEnvironment(valid)
    assert(defaults.baseUrl.toString == LlmConfig.DefaultBaseUrl)
    assert(defaults.model == LlmConfig.DefaultModel)
    assert(defaults.timeout.getSeconds == 30)
    assert(!defaults.toString.contains(fakeKey))
    assert(Try(LlmConfig.fromEnvironment(Map.empty)).isFailure)
    Seq(
      "LLM_API_KEY" -> "mock token",
      "LLM_BASE_URL" -> "http://example.com/v1",
      "LLM_BASE_URL" -> s"https://user:$fakeKey@example.com/v1",
      "LLM_BASE_URL" -> s"https://example.com/v1?token=$fakeKey",
      "LLM_MODEL" -> " ",
      "LLM_TIMEOUT_SECONDS" -> "0",
      "LLM_TIMEOUT_SECONDS" -> "1.5"
    ).foreach { case (key, value) =>
      val failure = Try(LlmConfig.fromEnvironment(valid.updated(key, value))).failed.get
      assert(!failure.getMessage.contains(fakeKey))
    }

    val success = response("""{"feature":"battery life"}""")
    success.putObject("usage").put("prompt_tokens", 12).put("completion_tokens", 7).put("total_tokens", 19)
    withResponse(200, success.toString) { result =>
      val completion = result.toOption.get
      assert(completion.content.path("feature").asText() == "battery life")
      assert(completion.usage.contains(TokenUsage(Some(12), Some(7), Some(19))))
    }
    val basic = response("{}")
    withResponse(200, basic.toString)(result => assert(result.toOption.get.usage.isEmpty))
    basic.putObject("usage").put("completion_tokens", 7).put("prompt_tokens", -1)
    withResponse(200, basic.toString)(result =>
      assert(result.toOption.get.usage.contains(TokenUsage(None, Some(7), None))))

    Seq("not JSON", "null", "{}", response("{} {}").toString, response("[]").toString,
      response("""{"feature":"battery","feature":"screen"}""").toString).foreach { payload =>
      withResponse(200, payload)(result => assert(result == Left(MalformedResponse)))
    }
    withResponse(200, response("{}", "length").toString)(result => assert(result == Left(IncompleteCompletion)))
    val refused = response("{}")
    refused.path("choices").path(0).path("message").asInstanceOf[ObjectNode].put("refusal", "declined")
    withResponse(200, refused.toString)(result => assert(result == Left(IncompleteCompletion)))

    Seq(401 -> AuthenticationFailed(401), 403 -> AuthenticationFailed(403),
      500 -> ServerError(500), 503 -> ServerError(503),
      400 -> UnexpectedStatus(400), 307 -> UnexpectedStatus(307)).foreach { case (status, expected) =>
      withResponse(status, s"response contains $fakeKey")(result => assert(result == Left(expected)))
    }
    val providerMessage = "Failed to generate JSON. Please adjust your prompt. See 'failed_generation' for more details."
    val cause = "max completion tokens reached before generating a valid document"
    val providerError = mapper.createObjectNode()
    val error = providerError.putObject("error").put("code", "json_validate_failed")
      .put("message", providerMessage).put("failed_generation", cause)
    withResponse(400, providerError.toString)(result => assert(result == Left(UnexpectedStatus(400,
      Some(ProviderDetail(Some("json_validate_failed"), Some(providerMessage), Some(cause)))))))
    error.put("failed_generation", "")
    withResponse(400, providerError.toString)(result => assert(result == Left(UnexpectedStatus(400,
      Some(ProviderDetail(Some("json_validate_failed"), Some(providerMessage), Some("empty failed generation")))))))
    error.put("failed_generation", s"Authorization: Bearer $fakeKey; mongodb://private; customer excerpt")
      .put("message", "private@example.invalid")
    withResponse(400, providerError.toString)(result => assert(result == Left(UnexpectedStatus(400,
      Some(ProviderDetail(Some("json_validate_failed"), None, None))))))
    error.put("code", fakeKey)
    withResponse(400, providerError.toString)(result => assert(result == Left(UnexpectedStatus(400))))
    withResponse(400, "")(result => assert(result == Left(UnexpectedStatus(400))))
    withResponse(429, "limited", Some("4"))(result => assert(result == Left(RateLimited(Some(4)))))
    withResponse(429, "limited", Some("Sat, 01 Jan 2000 00:00:00 GMT"))(result => assert(result == Left(RateLimited(Some(0)))))
    withResponse(429, "limited", Some(fakeKey))(result => assert(result == Left(RateLimited(None))))
    withResponse(200, success.toString, slowBody = true)(result => assert(result == Left(TimedOut)))
    println("PASS LLM configuration, strict request, token usage, malformed and incomplete replies, HTTP errors, and timeout")
  }
}
