package reviewlens.nlp

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Path, Paths}
import java.security.MessageDigest
import java.sql.Timestamp
import java.util.{HexFormat, Locale}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import reviewlens.nlp.aos.{T5Jvm, T5Projection}
import reviewlens.nlp.sentiment.ReviewSentiment
import scala.util.control.NonFatal

/** Defines the enriched review contract and the rules shared by serving and offline
  * replay. Original retains the validated intake fields. Enriched adds cleaned text,
  * stage statuses and feedback so downstream jobs can count reviews separately from opinions.
  */
object FeedbackPipeline {
  val AmazonRevision = "en_5.2.0_3.0_1700338170740"
  val defaultAliases: Map[String,String] = Map("battery life" -> "battery", "phone battery" -> "battery", "display" -> "screen")
  final case class Settings(threads: Int = 4, batchSize: Int = 4, maxBatchRows: Int = 32,
      aliases: Map[String,String] = defaultAliases, graphs: Path = T5Jvm.assets,
      tokenizer: Path = T5Jvm.source.resolve("tokenizer.json"),
      amazonModel: String = s"target/sentiment-downloads/${ReviewSentiment.Amazon}_$AmazonRevision") {
    require(threads > 0 && batchSize > 0 && maxBatchRows >= batchSize)
  }
  def fromEnvironment(env: Map[String,String] = sys.env): Settings = {
    def integer(name: String, default: Int): Int = env.get(name).fold(default)(_.toInt)
    val aliases = env.get("REVIEWLENS_FEATURE_ALIASES").fold(defaultAliases) { file =>
      import scala.jdk.CollectionConverters._
      java.nio.file.Files.readAllLines(Paths.get(file)).asScala.iterator.map(_.strip())
        .filterNot(line => line.isEmpty || line.startsWith("#")).map { line =>
          val fields = line.split("\t", -1).map(canonicalFeature)
          require(fields.length == 2 && fields.forall(_.nonEmpty), "Expected tab-separated feature and alias")
          fields(0) -> fields(1)
        }.toMap
    }
    Settings(integer("REVIEWLENS_T5_THREADS",4), integer("REVIEWLENS_T5_BATCH_SIZE",4),
      integer("REVIEWLENS_NLP_MAX_BATCH_ROWS",32),aliases,
      env.get("REVIEWLENS_T5_GRAPHS").fold(T5Jvm.assets)(Paths.get(_)),
      env.get("REVIEWLENS_T5_TOKENIZER").fold(T5Jvm.source.resolve("tokenizer.json"))(Paths.get(_)),
      env.getOrElse("REVIEWLENS_AMAZON_MODEL",Settings().amazonModel))
  }

  final case class Original(review_id: String, asin: String, parent_asin: String, user_id: String, rating: Int,
      title: String, text: String, timestamp: Long, review_datetime: Timestamp, helpful_vote: Option[Long],
      verified_purchase: Boolean)
  final case class Feedback(feedback_id: String, review_id: String, parent_asin: String, asin: String, user_id: String,
      event_timestamp: Timestamp, feedback_type: String, feature_raw: Option[String], feature_normalized: Option[String],
      opinion: Option[String], sentiment: String, sentiment_model: String, source_text: String, nlp_text: String,
      feature_start: Option[Int], feature_end: Option[Int], opinion_start: Option[Int], opinion_end: Option[Int],
      extraction_status: String, fallback_reason: Option[String], model_version: String)
  final case class Enriched(review: Original, nlp_text: String, extraction_status: String, t5_status: String,
      fallback_status: String, fallback_reason: Option[String], input_truncated: Boolean, feedback: Seq[Feedback])
  private[nlp] final case class Prepared(review: Original, text: String, arrival: Option[Long] = None,
      language: Option[String] = None)
  private[nlp] final case class Evidence(status: String, truncated: Boolean, projection: T5Projection.Projection,
      raw: String, retainedText: String = "")
  private[nlp] final case class Batch(records: Vector[Enriched], evidence: Vector[Evidence], fallbackRows: Int,
      t5Seconds: Double, fallbackSeconds: Double, arrivals: Vector[Long])
  private[nlp] val EmptyProjection = T5Projection.Projection(Vector.empty,Vector.empty,Vector.empty)

  def canonicalFeature(value: String): String =
    TextPreprocessor.normalizeWhitespace(value).toLowerCase(Locale.ROOT)

  /** Copies the input contract and preprocesses the body for live Kafka rows.
    * Offline callers may supply previously prepared text and language information.
    */
  private[nlp] def prepare(row: Row): Prepared = {
    val original = Original(row.getAs[String]("review_id"), row.getAs[String]("asin"), row.getAs[String]("parent_asin"),
      row.getAs[String]("user_id"), row.getAs[Int]("rating"), row.getAs[String]("title"), row.getAs[String]("text"),
      row.getAs[Long]("timestamp"), row.getAs[Timestamp]("review_datetime"),
      Option(row.getAs[java.lang.Long]("helpful_vote")).map(_.longValue), row.getAs[Boolean]("verified_purchase"))
    val fields = row.schema.fieldNames.toSet
    Prepared(original, if (fields("nlp_text")) row.getAs[String]("nlp_text") else TextPreprocessor.preprocess(original.text),
      Option.when(fields("_arrival_ms"))(row.getAs[Long]("_arrival_ms")),
      if (fields("language_code")) Option(row.getAs[String]("language_code")) else None)
  }

  private[nlp] def fallbackReason(evidence: Evidence): String =
    if (evidence.status == "inference_failure") "t5_inference_failure"
    else if (evidence.projection.targetless.nonEmpty) "targetless_complaint"
    else if (evidence.status == "empty_text") "empty_preprocessed_text"
    else "no_retained_feature_opinion"

  /** In serving mode, select usable text with zero retained T5 opinions, including
    * failed T5 inference. The previous flag exists for historical benchmark replay.
    */
  private[nlp] def fallbackIndices(evidence: Vector[Evidence], previous: Boolean = false): Vector[Int] =
    evidence.indices.filter { i =>
      val row = evidence(i)
      row.status != "empty_text" && row.status != "language_not_accepted" &&
        (previous || row.projection.retained.isEmpty)
    }.toVector

  /** Builds an output even when neither model produces a usable label.
    * Alias lookup normalizes feature names for analytics while preserving raw names
    * and spans. General sentiment has no feature, opinion or offsets.
    */
  private[nlp] def resolve(input: Prepared, evidence: Evidence, fallback: Option[String],
      attempted: Boolean, aliases: Map[String,String]): Enriched = {
    val r = input.review
    val features = evidence.projection.retained.map { t =>
      Feedback(t.opinionId.get, r.review_id,r.parent_asin,r.asin,r.user_id,r.review_datetime,"feature",
        Some(t.aspect),Some(aliases.getOrElse(canonicalFeature(t.aspect),canonicalFeature(t.aspect))),
        t.evidence.map(span => input.text.substring(span.start,span.end)),t.sentiment,T5Jvm.modelId,r.text,input.text,
        t.target.map(_.start),t.target.map(_.end),t.evidence.map(_.start),t.evidence.map(_.end),
        "classified",None,T5Jvm.revision)
    }
    val reason = Option.when(features.isEmpty && evidence.status != "language_not_accepted")(fallbackReason(evidence))
    val general = if (features.nonEmpty) Vector.empty else fallback.filter(Set("positive","negative")).toVector.map { label =>
      // Hash the review ID and general scope so the record can be retried or upserted.
      // Feature IDs come from T5Projection and include both spans and the polarity.
      val identity = s"general\u001f${r.review_id}"
      val id = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(identity.getBytes(UTF_8)))
      Feedback(id,r.review_id,r.parent_asin,r.asin,r.user_id,r.review_datetime,"general",
        None,None,None,label,ReviewSentiment.Amazon,r.text,input.text,None,None,None,None,"classified",reason,AmazonRevision)
    }
    val feedback = features ++ general
    val outcome = if (feedback.nonEmpty) "classified"
      else if (attempted) "inference_failure" else evidence.status
    val fallbackStatus = if (!attempted) "not_run" else if (fallback.exists(Set("positive","negative"))) "scored"
      else "inference_failure"
    Enriched(r,input.text,outcome,evidence.status,fallbackStatus,reason,evidence.truncated,feedback)
  }

  /** Opens both models once. Release the native T5 instance if Amazon loading fails. */
  def open(spark: SparkSession, settings: Settings): FeedbackPipeline = {
    import spark.implicits._
    val model = new T5Jvm(settings.threads, graphDirectory = settings.graphs, tokenizerFile = settings.tokenizer)
    try {
      val amazon = ReviewSentiment.load(Seq("" -> "").toDF("review_key","nlp_text"),Some(settings.amazonModel))
      new FeedbackPipeline(spark,settings,model,amazon)
    } catch { case NonFatal(error) => model.close(); throw error }
  }
}

/** Enriches a bounded Spark micro-batch. It runs T5 on the driver, scores only
  * selected reviews with Spark NLP, then assembles records in original input order.
  */
final class FeedbackPipeline private (spark: SparkSession, val settings: FeedbackPipeline.Settings,
    model: T5Jvm, amazon: ReviewSentiment) extends AutoCloseable {
  import FeedbackPipeline._

  /** Returns one envelope for each accepted input row, including empty feedback. */
  def enrich(batch: DataFrame): Vector[Enriched] = process(batch).records

  private[nlp] def process(batch: DataFrame, previous: Boolean = false): Batch = {
    val rows = batch.take(settings.maxBatchRows+1).toVector
    require(rows.size <= settings.maxBatchRows, "Configure source micro-batch limit within the driver bound")
    processPrepared(rows.map(prepare), previous)
  }

  /** Tokenizes usable reviews, groups similar lengths to reduce padding, and grounds
    * the generated output against the retained text. Encoding failure has row scope.
    * A generation or projection error marks that inference group as failed.
    */
  private[nlp] def extract(inputs: Vector[Prepared], revised: Boolean, languageGate: Boolean): Vector[Evidence] = {
    val evidence = Array.fill(inputs.size)(Evidence("empty_text",false,EmptyProjection,""))
    val eligible = inputs.zipWithIndex.flatMap { case (input,index) =>
      if (languageGate && !input.language.contains("eng")) {
        evidence(index) = Evidence("language_not_accepted",false,EmptyProjection,""); None
      } else if (input.text.trim.isEmpty) None
      else try Some((input,index,model.encode(input.text))) catch {
        case NonFatal(error) =>
          System.err.println(s"T5 tokenization failure for ${input.review.review_id}: ${error.getClass.getSimpleName}")
          evidence(index) = Evidence("inference_failure",false,EmptyProjection,""); None
      }
    }.sortBy { case (_,index,packet) => (packet.ids.size,index) }
    eligible.grouped(settings.batchSize).foreach { group =>
      try {
        val results = model.generate(group.map(_._3))
        group.zip(results).foreach { case ((input,index,_),result) =>
          val projection = T5Projection.project(input.review.review_id,input.review.parent_asin,result.input.retained,
            result.raw,revised)
          val status = if (projection.retained.nonEmpty) "feature_scored"
            else if (projection.native.nonEmpty || projection.malformed.nonEmpty) "insufficient_evidence"
            else "no_triplets"
          evidence(index) = Evidence(status,result.input.retained != input.text,projection,result.raw,result.input.retained)
        }
      } catch { case NonFatal(error) =>
        System.err.println(s"T5 inference failure for ${group.size} inputs: ${error.getClass.getSimpleName}")
        group.foreach { case (_,index,packet) =>
          evidence(index) = Evidence("inference_failure",packet.retained != packet.text,EmptyProjection,"")
        }
      }
    }
    evidence.toVector
  }

  /** Returns scored fallback labels keyed by input position. If Spark inference fails,
    * resolve records the failed attempt without substituting a sentiment.
    */
  private[nlp] def score(inputs: Vector[Prepared], indices: Vector[Int]): Map[Int,String] = {
    import spark.implicits._
    if (indices.isEmpty) Map.empty
    else try {
      val selected = indices.map(i => i -> inputs(i).text).toDF("ordinal","nlp_text")
      amazon.transformAssumingEnglish(selected).select("ordinal","sentiment_label","sentiment_status")
        .collect().iterator.filter(_.getString(2)=="scored").map(row => row.getInt(0) -> row.getString(1)).toMap
    } catch { case NonFatal(error) =>
      System.err.println(s"Amazon inference failure for ${indices.size} inputs: ${error.getClass.getSimpleName}")
      Map.empty
    }
  }

  private[nlp] def processPrepared(inputs: Vector[Prepared], previous: Boolean = false): Batch = {
    val t5Start = System.nanoTime()
    val evidence = extract(inputs,revised = !previous,languageGate = previous)
    val t5Seconds = (System.nanoTime()-t5Start)/1e9
    val selected = fallbackIndices(evidence,previous)
    val fallbackStart = System.nanoTime()
    val scored = score(inputs,selected)
    val fallbackSeconds = (System.nanoTime()-fallbackStart)/1e9
    val attempted = selected.toSet
    val enriched = inputs.indices.map(i => resolve(inputs(i),evidence(i),scored.get(i),attempted(i),settings.aliases)).toVector
    Batch(enriched,evidence,selected.size,t5Seconds,fallbackSeconds,inputs.flatMap(_.arrival))
  }

  override def close(): Unit = model.close()
}
