package reviewlens.nlp.integration

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.sql.Timestamp
import java.util.stream.Collectors

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.spark.sql.functions._
import org.apache.spark.sql.SparkSession
import reviewlens.nlp.{FeedbackPipeline, TextPreprocessor}
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Offline inference for the frozen reference CSV of 900 reviews. Writes T5 and
  * Amazon prediction JSONL plus resume progress. The separate Python scorer uses
  * saved judgments and can reproduce scores without running this inference job.
  */
object Checkpoint900Evaluation {
  private val evidenceDir = Paths.get(sys.env.getOrElse("REVIEWLENS_EVAL_DIR",
    "artifacts/nlp_evaluation/checkpoint_rl900"))
  private val out = evidenceDir.resolve("pipeline")

  def main(args: Array[String]): Unit = {
    Files.createDirectories(out)
    val spark = OfflineSparkSession.open("ReviewLens checkpoint-RL900 independent evaluation")
    try {
      val reviews = spark.read.option("header", "true").option("multiLine", "true").option("escape", "\"")
        .csv(evidenceDir.resolve("reference_reviews.csv").toString)
        .collect().toVector.map { row =>
          val original = row.getAs[String]("review_text")
          val title = row.getAs[String]("review_title")
          FeedbackPipeline.Original(
            row.getAs[String]("review_id"), "", "", "", 3, title, original, 0,
            new Timestamp(0), None, false)
        }

      require(reviews.size == 900, s"Expected 900 complete review rows, found ${reviews.size}")
      val inputs = reviews.map { review =>
        FeedbackPipeline.Prepared(
          review,
          TextPreprocessor.preprocess(review.text),
          language = Some("eng"))
      }

      val progress = out.resolve("progress.json")
      val checkpoint = out.resolve("t5_predictions.jsonl")
      val fallbackCheckpoint = out.resolve("distilbert_predictions.jsonl")

      // Resume T5 by review ID. The Amazon file below is regenerated from the full
      // set of reviews with no retained feature opinion. Use scratch evidence paths
      // so regeneration cannot overwrite the original audited files.
      val cached: Map[String, String] = if (Files.exists(checkpoint)) {
        Files.readAllLines(checkpoint, StandardCharsets.UTF_8).asScala.iterator
          .filter(_.trim.nonEmpty)
          .map { line =>
            val node = new ObjectMapper().readTree(line)
            node.get("review_id").asText() -> line
          }.toMap
      } else Map.empty

      Using.resource(FeedbackPipeline.open(spark, FeedbackPipeline.fromEnvironment())) { pipeline =>
        val missing = inputs.indices.filter(i => !cached.contains(inputs(i).review.review_id)).toVector
        val fresh = pipeline.extract(missing.map(inputs), revised = true, languageGate = false)
        val writer = Files.newBufferedWriter(checkpoint, StandardCharsets.UTF_8,
          StandardOpenOption.CREATE, StandardOpenOption.APPEND)
        val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
        try {
          missing.zip(fresh).foreach { case (index, evidence) =>
            val input = inputs(index)
            val record = Map(
              "review_id" -> input.review.review_id,
              "title" -> input.review.title,
              "original_text" -> input.review.text,
              "nlp_text" -> input.text,
              "input_truncated" -> evidence.truncated,
              "t5_status" -> evidence.status,
              "raw_output" -> evidence.raw,
              "retained_text" -> evidence.retainedText,
              "native_triplets" -> evidence.projection.native.map(t => Map(
                "feature" -> t.aspect,
                "opinion" -> t.evidence.map(span => input.text.substring(span.start, span.end)).getOrElse(t.opinion),
                "sentiment" -> t.sentiment,
                "target" -> t.target.map(span => input.text.substring(span.start, span.end)),
                "opinion_text" -> t.opinion,
                "reason" -> t.reason)),
              "retained_triplets" -> evidence.projection.retained.map(t => Map(
                "opinion_id" -> t.opinionId,
                "feature" -> t.aspect,
                "opinion" -> t.evidence.map(span => input.text.substring(span.start, span.end)).getOrElse(t.opinion),
                "sentiment" -> t.sentiment,
                "feature_span" -> t.target.map(span => Map("start" -> span.start, "end" -> span.end)),
                "opinion_span" -> t.evidence.map(span => Map("start" -> span.start, "end" -> span.end))))
            )
            writer.write(mapper.writeValueAsString(record))
            writer.newLine()
            writer.flush()
          }
        } finally writer.close()

        val t5ById: Map[String, com.fasterxml.jackson.databind.JsonNode] = if (Files.exists(checkpoint)) {
          Files.readAllLines(checkpoint, StandardCharsets.UTF_8).asScala.iterator
            .filter(_.trim.nonEmpty)
            .map(line => new ObjectMapper().readTree(line))
            .map(node => node.get("review_id").asText() -> node).toMap
        } else Map.empty

        val selected = inputs.indices.filter { index =>
          val id = inputs(index).review.review_id
          val node = t5ById.get(id)
          val retained = node.flatMap(n => Option(n.get("retained_triplets"))).exists(_.size() > 0)
          !retained
        }.toVector

        val fallback = pipeline.score(inputs, selected)
        val fallbackWriter = Files.newBufferedWriter(fallbackCheckpoint, StandardCharsets.UTF_8,
          StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
        try {
          selected.foreach { index =>
            val input = inputs(index)
            val record = Map(
              "review_id" -> input.review.review_id,
              "fallback_attempted" -> true,
              "fallback_status" -> fallback.get(index).fold("inference_failure")(label => "scored"),
              "sentiment" -> fallback.get(index)
            )
            fallbackWriter.write(mapper.writeValueAsString(record))
            fallbackWriter.newLine()
          }
        } finally fallbackWriter.close()

        val progressRecord = Map(
          "stage" -> "pipeline_checkpoint_saved",
          "evaluated_reviews" -> reviews.size,
          "t5_cache_entries" -> t5ById.size,
          "distilbert_routed_reviews" -> selected.size,
          "distilbert_scored_reviews" -> fallback.size,
          "checkpoint" -> checkpoint.toString,
          "distilbert_checkpoint" -> fallbackCheckpoint.toString
        )
        Files.write(progress, mapper.writeValueAsBytes(progressRecord),
          StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
      }
    } finally spark.stop()
  }
}
