package reviewlens.llm

import java.net.http.{HttpClient, HttpRequest, HttpResponse, HttpTimeoutException}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import com.fasterxml.jackson.core.{JsonParser, JsonProcessingException}
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode

object LlmClient {
  final case class Message(role: String, content: String)
  final case class TokenUsage(promptTokens: Option[Long], completionTokens: Option[Long],
                              totalTokens: Option[Long])
  final case class Completion(content: ObjectNode, usage: Option[TokenUsage])

  final case class ProviderDetail(code: Option[String], message: Option[String], cause: Option[String])
  sealed trait Error
  final case class AuthenticationFailed(status: Int, detail: Option[ProviderDetail] = None) extends Error
  final case class RateLimited(retryAfterSeconds: Option[Long], detail: Option[ProviderDetail] = None) extends Error
  final case class ServerError(status: Int, detail: Option[ProviderDetail] = None) extends Error
  final case class UnexpectedStatus(status: Int, detail: Option[ProviderDetail] = None) extends Error
  case object TimedOut extends Error
  case object Interrupted extends Error
  case object TransportError extends Error
  case object MalformedResponse extends Error
  case object IncompleteCompletion extends Error

  private val requestMapper = new ObjectMapper()
  private[llm] def requestBody(model: String, messages: Seq[Message], schemaName: String,
                               schema: ObjectNode, maxCompletionTokens: Int): String = {
    val payload = requestMapper.createObjectNode()
    payload.put("model", model)
    payload.put("max_completion_tokens", maxCompletionTokens)
    val conversation = payload.putArray("messages")
    messages.foreach { message =>
      conversation.addObject().put("role", message.role).put("content", message.content)
    }
    val format = payload.putObject("response_format")
    format.put("type", "json_schema")
    format.putObject("json_schema").put("name", schemaName).put("strict", true)
      .set[JsonNode]("schema", schema)

    requestMapper.writeValueAsString(payload)
  }
}

/** Synchronous chat completions with one request per call and no application-level retries. */
final class LlmClient(config: LlmConfig) {
  import LlmClient._

  private[llm] def model: String = config.model

  private val mapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
  private val http = HttpClient.newBuilder().connectTimeout(config.timeout)
    .followRedirects(HttpClient.Redirect.NEVER).build()

  /** Groq enforces the supplied JSON schema. The client checks the response envelope
    * and parses the completed JSON object. Callers supply a Groq-compatible schema.
    */
  def complete(messages: Seq[Message], schemaName: String, schema: ObjectNode,
               maxCompletionTokens: Int = 512): Either[Error, Completion] = {
    require(messages.nonEmpty, "At least one chat message is required")
    require(schemaName.matches("[A-Za-z0-9_-]{1,64}"), "Invalid JSON schema name")
    require(schema.path("type").asText() == "object", "The JSON schema root must be an object")
    require(maxCompletionTokens > 0, "maxCompletionTokens must be positive")

    val request = HttpRequest.newBuilder(config.completionsUrl)
      .timeout(config.timeout)
      .header("Authorization", s"Bearer ${config.apiKey}")
      .header("Content-Type", "application/json")
      .header("Accept", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(requestBody(model, messages, schemaName, schema, maxCompletionTokens), UTF_8))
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

    lazy val detail = providerDetail(response.body())
    response.statusCode() match {
      case 200 => parse(response.body())
      case status @ (401 | 403) => Left(AuthenticationFailed(status, detail))
      case 429 =>
        val retryAfter = response.headers().firstValue("Retry-After")
        val delay = Option(retryAfter.orElse(null)).map(_.trim).flatMap { value =>
          value.toLongOption.filter(_ >= 0).orElse(scala.util.Try {
            val at = java.time.ZonedDateTime.parse(value, java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME)
            (at.toEpochSecond - java.time.Instant.now().getEpochSecond).max(0L)
          }.toOption)
        }
        Left(RateLimited(delay, detail))
      case status if status >= 500 && status <= 599 => Left(ServerError(status, detail))
      case status => Left(UnexpectedStatus(status, detail))
    }
  }

  // Error messages and failed_generation can echo prompts, credentials or customer text.
  // Keep only recognized provider vocabulary. Never propagate a parser exception or raw body.
  private def providerDetail(body: String): Option[ProviderDetail] = {
    if (body.length > 65536) return None
    try {
      val root = mapper.readTree(body)
      if (root == null) return None
      val error = root.path("error")
      def known(field: String, values: String*): Option[String] =
        values.find(_ == error.path(field).asText(""))
      val code = known("code", "json_validate_failed", "invalid_api_key", "model_not_found",
        "rate_limit_exceeded", "context_length_exceeded", "invalid_request_error", "invalid_json_schema")
      val message = known("message", "Failed to generate JSON. Please adjust your prompt. See 'failed_generation' for more details.",
        "Failed to validate JSON. Please adjust your prompt. See 'failed_generation' for more details.", "Invalid API Key")
      val generation = error.path("failed_generation")
      val cause = known("failed_generation", "max completion tokens reached before generating a valid document")
        .orElse(Option.when(generation.isTextual && generation.textValue().isBlank)("empty failed generation"))
      Option.when(code.nonEmpty || message.nonEmpty || cause.nonEmpty)(ProviderDetail(code, message, cause))
    } catch {
      case _: JsonProcessingException => None
    }
  }

  private def parse(body: String): Either[Error, Completion] = try {
    val envelope = mapper.readTree(body)
    if (envelope == null || !envelope.isObject) return Left(MalformedResponse)
    val choices = envelope.path("choices")
    val choice = choices.path(0)
    val message = choice.path("message")
    val reason = choice.path("finish_reason")
    if (!choices.isArray || !choice.isObject || !message.isObject || !reason.isTextual)
      return Left(MalformedResponse)
    if (reason.asText() != "stop" || message.path("refusal").asText("").nonEmpty)
      return Left(IncompleteCompletion)

    val text = message.path("content")
    if (!text.isTextual) return Left(MalformedResponse)
    mapper.readTree(text.textValue()) match {
      case content: ObjectNode => Right(Completion(content, usage(envelope.path("usage"))))
      case _ => Left(MalformedResponse)
    }
  } catch {
    case _: JsonProcessingException => Left(MalformedResponse)
  }

  private def usage(node: JsonNode): Option[TokenUsage] = {
    def count(field: String): Option[Long] =
      Option(node.get(field)).filter(n => n.isIntegralNumber && n.canConvertToLong && n.asLong() >= 0)
        .map(_.asLong())

    val usage = TokenUsage(count("prompt_tokens"), count("completion_tokens"), count("total_tokens"))
    Option.when(usage.promptTokens.nonEmpty || usage.completionTokens.nonEmpty ||
      usage.totalTokens.nonEmpty)(usage)
  }
}
