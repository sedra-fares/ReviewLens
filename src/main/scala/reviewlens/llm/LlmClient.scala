package reviewlens.llm

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse, HttpTimeoutException}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import com.fasterxml.jackson.core.{JsonParser, JsonProcessingException}
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode

import scala.util.Try

object LlmClient {
  final case class Message(role: String, content: String)
  final case class TokenUsage(promptTokens: Option[Long], completionTokens: Option[Long],
                              totalTokens: Option[Long])
  final case class InferenceTimings(totalNanos: Option[Long], loadNanos: Option[Long],
                                    promptEvalNanos: Option[Long], evalNanos: Option[Long])
  final case class Completion(content: ObjectNode, usage: Option[TokenUsage], timings: Option[InferenceTimings] = None)

  sealed trait Error
  final case class RateLimited(retryAfterSeconds: Option[Long]) extends Error
  final case class ServerError(status: Int) extends Error
  final case class UnexpectedStatus(status: Int) extends Error
  case object TimedOut extends Error
  case object Interrupted extends Error
  case object TransportError extends Error
  case object MalformedResponse extends Error
  case object IncompleteCompletion extends Error

  private[llm] val ChatTemplateReserve = 256
  private[llm] val CompletionTokens = 768

  private val requestMapper = new ObjectMapper()
  private[llm] def requestBody(model: String, messages: Seq[Message], schema: ObjectNode, contextSize: Int): String = {
    val payload = requestMapper.createObjectNode().put("model", model).put("think", false)
      .put("stream", false).put("keep_alive", "5m")
    payload.putObject("options").put("temperature", 0).put("num_ctx", contextSize).put("num_predict", CompletionTokens)
    payload.set[JsonNode]("format", schema)
    val conversation = payload.putArray("messages")
    messages.foreach { message =>
      conversation.addObject().put("role", message.role).put("content", message.content)
    }
    requestMapper.writeValueAsString(payload)
  }
}

/** Synchronous chat completions with one request per call and no application-level retries. */
final class LlmClient(config: LlmConfig) {
  import LlmClient._

  private[llm] def model: String = config.model
  private[llm] def contextSize: Int = config.contextSize

  private val mapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
  private val http = HttpClient.newBuilder().connectTimeout(config.timeout)
    .followRedirects(HttpClient.Redirect.NEVER).build()

  /** Send one native Ollama request and parse the completed JSON object. */
  def complete(messages: Seq[Message], schema: ObjectNode): Either[Error, Completion] = {
    require(messages.nonEmpty, "At least one chat message is required")
    require(schema.path("type").asText() == "object", "The JSON schema root must be an object")

    val request = HttpRequest.newBuilder(config.completionsUrl)
      .timeout(config.timeout)
      .header("Content-Type", "application/json")
      .header("Accept", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(requestBody(model, messages, schema, contextSize), UTF_8))
      .build()
    val pending = http.sendAsync(request, HttpResponse.BodyHandlers.ofString(UTF_8))
    val response = try pending.get(config.timeout.toMillis, TimeUnit.MILLISECONDS) catch {
      case _: TimeoutException =>
        pending.cancel(true)
        return Left(TimedOut)
      case _: InterruptedException =>
        pending.cancel(true)
        Thread.currentThread().interrupt()
        return Left(Interrupted)
      case error: ExecutionException =>
        return Left(error.getCause match {
          case _: HttpTimeoutException => TimedOut
          case _ => TransportError
        })
    }

    response.statusCode() match {
      case 200 => parse(response.body())
      case 429 =>
        val retryAfter = response.headers().firstValue("Retry-After")
        val delay = Option(retryAfter.orElse(null)).map(_.trim).flatMap { value =>
          value.toLongOption.filter(_ >= 0).orElse(scala.util.Try {
            val at = java.time.ZonedDateTime.parse(value, java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME)
            (at.toEpochSecond - java.time.Instant.now().getEpochSecond).max(0L)
          }.toOption)
        }
        Left(RateLimited(delay))
      case status if status >= 500 && status <= 599 => Left(ServerError(status))
      case status => Left(UnexpectedStatus(status))
    }
  }

  private def parse(body: String): Either[Error, Completion] = try {
    val envelope = mapper.readTree(body)
    if (envelope == null || !envelope.isObject || !envelope.path("done").isBoolean)
      return Left(MalformedResponse)
    if (!envelope.path("done").asBoolean() || envelope.path("done_reason").asText() != "stop")
      return Left(IncompleteCompletion)

    val text = envelope.path("message").path("content")
    if (!text.isTextual) return Left(MalformedResponse)
    def metric(field: String): Option[Long] =
      Option(envelope.get(field)).filter(n => n.isIntegralNumber && n.canConvertToLong && n.asLong() >= 0).map(_.asLong())
    val prompt = metric("prompt_eval_count")
    val completion = metric("eval_count")
    val total = for (p <- prompt; c <- completion if p <= Long.MaxValue - c) yield p + c
    val timings = InferenceTimings(metric("total_duration"), metric("load_duration"),
      metric("prompt_eval_duration"), metric("eval_duration"))
    mapper.readTree(text.textValue()) match {
      case content: ObjectNode => Right(Completion(content,
        Option.when(prompt.nonEmpty || completion.nonEmpty)(TokenUsage(prompt, completion, total)),
        Option.when(Vector(timings.totalNanos, timings.loadNanos, timings.promptEvalNanos, timings.evalNanos)
          .exists(_.nonEmpty))(timings)))
      case _ => Left(MalformedResponse)
    }
  } catch {
    case _: JsonProcessingException => Left(MalformedResponse)
  }
}

final class LlmConfig private (
    val baseUrl: URI,
    val model: String,
    val timeout: Duration,
    val contextSize: Int
) {
  private[llm] val completionsUrl: URI =
    URI.create(baseUrl.toASCIIString.stripSuffix("/") + "/api/chat")
}

object LlmConfig {
  val DefaultBaseUrl = "http://localhost:11434"
  val DefaultModel = "qwen3.5:4b-q4_K_M"
  val DefaultTimeoutSeconds = 120
  val DefaultContextSize = 4096

  def fromEnvironment(env: Map[String, String] = sys.env): LlmConfig = {
    val baseUrl = Try(new URI(env.getOrElse("LLM_BASE_URL", DefaultBaseUrl).trim)).toOption
      .filter { url =>
        val loopback = Set("localhost", "127.0.0.1", "[::1]")
        url.getHost != null &&
          ("http".equalsIgnoreCase(url.getScheme) || "https".equalsIgnoreCase(url.getScheme)) &&
          loopback.exists(_.equalsIgnoreCase(url.getHost)) &&
          url.getRawUserInfo == null && url.getRawQuery == null && url.getRawFragment == null &&
          (url.getPort == -1 || (url.getPort >= 1 && url.getPort <= 65535))
      }.getOrElse(throw new IllegalArgumentException(
        "LLM_BASE_URL must be a loopback HTTP or HTTPS URL, without credentials, query, or fragment"))

    val model = env.getOrElse("LLM_MODEL", DefaultModel).trim
    require(model.nonEmpty && model.forall(c => !c.isWhitespace && !c.isControl),
      "LLM_MODEL must be a nonempty model identifier without whitespace")

    val seconds = env.getOrElse("LLM_TIMEOUT_SECONDS", DefaultTimeoutSeconds.toString).trim
      .toIntOption.filter(_ > 0).getOrElse(throw new IllegalArgumentException(
        "LLM_TIMEOUT_SECONDS must be a positive integer"))
    val minimumContext = LlmClient.CompletionTokens + LlmClient.ChatTemplateReserve + 1
    val contextSize = env.get("LLM_CONTEXT_SIZE").fold(DefaultContextSize)(_.trim.toIntOption
      .filter(_ >= minimumContext).getOrElse(throw new IllegalArgumentException(
        s"LLM_CONTEXT_SIZE must be an integer of at least $minimumContext")))
    new LlmConfig(baseUrl, model, Duration.ofSeconds(seconds.toLong), contextSize)
  }
}
