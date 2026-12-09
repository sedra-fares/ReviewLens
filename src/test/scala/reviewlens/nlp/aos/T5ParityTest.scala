package reviewlens.nlp.aos

import java.nio.file.Files

import com.fasterxml.jackson.databind.JsonNode
import reviewlens.nlp.FeedbackPipeline
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Compares live FP32 tokenization, generation and decoding with a pinned reference
  * fixture. This detects tokenizer and graph mismatches after restoring model files.
  */
object T5ParityTest {
  private def ids(row: JsonNode, field: String): Vector[Long] =
    row.get(field).elements.asScala.map(_.asLong()).toVector

  def main(args: Array[String]): Unit = {
    val settings = FeedbackPipeline.fromEnvironment()
    val fixture = Using.resource(Files.lines(settings.graphs.resolve("reference.jsonl"))) { lines =>
      lines.iterator.asScala.map(T5Jvm.mapper.readTree(_: String)).find(_.has("input_ids"))
        .getOrElse(sys.error("No T5 reference fixture with token IDs"))
    }

    Using.resource(new T5Jvm(settings.threads, graphDirectory = settings.graphs, tokenizerFile = settings.tokenizer)) { model =>
      val result = model.predict(Vector(fixture.get("text").asText())).rows.head
      require(result.input.ids == ids(fixture, "input_ids"), "T5 tokenizer mismatch")
      require(result.generated == ids(fixture, "generated"), "T5 generation mismatch")
      require(result.raw == fixture.get("raw").asText(), "T5 text decoding mismatch")
      println(s"PASS T5 FP32 tokenizer, generation and decoding parity: ${result.raw}")
    }
  }
}
