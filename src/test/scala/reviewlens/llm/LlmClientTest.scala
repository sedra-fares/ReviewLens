package reviewlens.llm

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.sun.net.httpserver.HttpServer
import reviewlens.llm.LlmClient._
import scala.util.Try

object LlmClientTest {
  private val mapper = new ObjectMapper
  private val schema = mapper.readTree("""{"type":"object","additionalProperties":false}""").asInstanceOf[ObjectNode]
  private val messages = Vector(Message("user", "Synthetic prompt"))

  private def withResponse(status: Int, payload: String, slow: Boolean = false, contextOverride: Option[String] = None)(check: Either[Error, Completion] => Unit): Unit = {
    val calls = new AtomicInteger
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/api/chat", exchange => {
      try {
        val body = mapper.readTree(exchange.getRequestBody)
        val matches = exchange.getRequestMethod == "POST" &&
          exchange.getRequestHeaders.getFirst("Authorization") == null &&
          body.path("format") == schema && body.path("think").isBoolean && !body.path("think").asBoolean() &&
          body.path("stream").isBoolean && !body.path("stream").asBoolean() &&
          body.path("model").asText() == LlmConfig.DefaultModel && body.path("keep_alive").asText() == "5m" &&
          body.path("options").path("num_predict").asInt() == 768 && body.path("options").path("num_ctx").asInt() == contextOverride.fold(4096)(_.toInt) && body.path("messages").get(0).path("content").asText() == messages.head.content
        if (matches) calls.incrementAndGet()
        exchange.getResponseHeaders.set("Retry-After", "4")
        val bytes = payload.getBytes(UTF_8)
        exchange.sendResponseHeaders(if (matches) status else 400, bytes.length)
        if (slow) Thread.sleep(1800)
        exchange.getResponseBody.write(bytes)
      } catch {
        case _: java.io.IOException if slow => ()
      } finally exchange.close()
    })
    server.start()
    try {
      val config = LlmConfig.fromEnvironment(Map("LLM_BASE_URL" -> s"http://127.0.0.1:${server.getAddress.getPort}",
        "LLM_TIMEOUT_SECONDS" -> (if (slow) "1" else "5")) ++
        contextOverride.map("LLM_CONTEXT_SIZE" -> _))
      check(new LlmClient(config).complete(messages, schema))
      assert(calls.get() == 1)
    } finally server.stop(0)
  }

  def main(args: Array[String]): Unit = {
    assert(LlmConfig.fromEnvironment(Map.empty).model == "qwen3.5:4b-q4_K_M")
    assert(Try(LlmConfig.fromEnvironment(Map("LLM_BASE_URL" -> "https://example.com"))).isFailure)
    assert(Try(LlmConfig.fromEnvironment(Map("LLM_TIMEOUT_SECONDS" -> "0"))).isFailure)
    assert(LlmConfig.fromEnvironment(Map.empty).contextSize == 4096)
    for (value <- Vector("1024", "invalid", "99999999999"))
      assert(Try(LlmConfig.fromEnvironment(Map("LLM_CONTEXT_SIZE" -> value))).isFailure)
    val native = """{"done":true,"done_reason":"stop","message":{"content":"{}"},"prompt_eval_count":12,
      "eval_count":7,"total_duration":100,"load_duration":20,"prompt_eval_duration":30,"eval_duration":40}"""
    withResponse(200, native) { result =>
      val completed = result.toOption.get
      assert(completed.usage.contains(TokenUsage(Some(12), Some(7), Some(19))))
      assert(completed.timings.contains(InferenceTimings(Some(100), Some(20), Some(30), Some(40))))
    }
    withResponse(200, native, contextOverride = Some("8192"))(r => assert(r.isRight))
    withResponse(200, native.replace("\"stop\"", "\"length\""))(r => assert(r == Left(IncompleteCompletion)))
    withResponse(200, native.replace("\"{}\"", "\"{} {}\""))(r => assert(r == Left(MalformedResponse)))
    withResponse(200, "{}")(r => assert(r == Left(MalformedResponse)))
    withResponse(429, "private body")(r => assert(r == Left(RateLimited(Some(4)))))
    withResponse(503, "private body")(r => assert(r == Left(ServerError(503))))
    withResponse(400, "private body")(r => assert(r == Left(UnexpectedStatus(400))))
    withResponse(200, native, slow = true)(r => assert(r == Left(TimedOut)))
    println("PASS native Ollama request, timing metrics, malformed responses, HTTP errors and timeout")
  }
}
