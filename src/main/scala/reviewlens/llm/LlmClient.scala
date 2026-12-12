package reviewlens.llm

import java.net.http.{HttpClient, HttpRequest, HttpResponse, HttpTimeoutException}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode

object LlmClient {
  final case class Message(role: String, content: String)
  final case class TokenUsage(promptTokens: Option[Long], completionTokens: Option[Long],
                              totalTokens: Option[Long])
  final case class Completion(content: ObjectNode, usage: Option[TokenUsage])

  sealed trait Error
  final case class AuthenticationFailed(status: Int) extends Error
  final case class RateLimited(retryAfterSeconds: Option[Long]) extends Error
  final case class ServerError(status: Int) extends Error
  final case class UnexpectedStatus(status: Int) extends Error
  case object TimedOut extends Error
  case object Interrupted extends Error
  case object TransportError extends Error
  case object MalformedResponse extends Error
  case object IncompleteCompletion extends Error
}

/** Synchronous chat completions with one request per call and no application-level retries. */
final class LlmClient(config: LlmConfig) {
  import LlmClient._

  private val mapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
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

    val payload = mapper.createObjectNode()
    payload.put("model", config.model)
    payload.put("max_completion_tokens", maxCompletionTokens)
    val conversation = payload.putArray("messages")
    messages.foreach { message =>
      conversation.addObject().put("role", message.role).put("content", message.content)
    }
    val format = payload.putObject("response_format")
    format.put("type", "json_schema")
    format.putObject("json_schema").put("name", schemaName).put("strict", true)
      .set[JsonNode]("schema", schema)

    val request = HttpRequest.newBuilder(config.completionsUrl)
      .timeout(config.timeout)
      .header("Authorization", s"Bearer ${config.apiKey}")
      .header("Content-Type", "application/json")
      .header("Accept", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(payload), UTF_8))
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
      case status @ (401 | 403) => Left(AuthenticationFailed(status))
      case 429 =>
        val retryAfter = response.headers().firstValue("Retry-After")
        Left(RateLimited(Option(retryAfter.orElse(null)).flatMap(_.trim.toLongOption).filter(_ >= 0)))
      case status if status >= 500 && status <= 599 => Left(ServerError(status))
      case status => Left(UnexpectedStatus(status))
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
