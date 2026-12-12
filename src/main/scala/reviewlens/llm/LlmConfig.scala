package reviewlens.llm

import java.net.URI
import java.time.Duration
import scala.util.Try

final class LlmConfig private (
    private[llm] val apiKey: String,
    val baseUrl: URI,
    val model: String,
    val timeout: Duration
) {
  private[llm] val completionsUrl: URI =
    URI.create(baseUrl.toASCIIString.stripSuffix("/") + "/chat/completions")
}

object LlmConfig {
  val DefaultBaseUrl = "https://api.groq.com/openai/v1"
  val DefaultModel = "openai/gpt-oss-20b"
  val DefaultTimeoutSeconds = 30

  def fromEnvironment(env: Map[String, String] = sys.env): LlmConfig = {
    val apiKey = env.getOrElse("LLM_API_KEY", "").trim
    require(apiKey.nonEmpty && apiKey.forall(c => c >= '!' && c <= '~'),
      "LLM_API_KEY must be a nonempty bearer token without whitespace")

    val baseUrl = Try(new URI(env.getOrElse("LLM_BASE_URL", DefaultBaseUrl).trim)).toOption
      .filter { url =>
        val loopback = Set("localhost", "127.0.0.1", "[::1]")
        url.getHost != null &&
          ("https".equalsIgnoreCase(url.getScheme) ||
            ("http".equalsIgnoreCase(url.getScheme) && loopback.exists(_.equalsIgnoreCase(url.getHost)))) &&
          url.getRawUserInfo == null && url.getRawQuery == null && url.getRawFragment == null &&
          (url.getPort == -1 || (url.getPort >= 1 && url.getPort <= 65535))
      }.getOrElse(throw new IllegalArgumentException(
        "LLM_BASE_URL must be an absolute HTTPS URL or an HTTP loopback URL, without credentials, query, or fragment"))

    val model = env.getOrElse("LLM_MODEL", DefaultModel).trim
    require(model.nonEmpty && model.forall(c => !c.isWhitespace && !c.isControl),
      "LLM_MODEL must be a nonempty model identifier without whitespace")

    val seconds = env.getOrElse("LLM_TIMEOUT_SECONDS", DefaultTimeoutSeconds.toString).trim
      .toIntOption.filter(_ > 0).getOrElse(throw new IllegalArgumentException(
        "LLM_TIMEOUT_SECONDS must be a positive integer"))
    new LlmConfig(apiKey, baseUrl, model, Duration.ofSeconds(seconds.toLong))
  }
}
