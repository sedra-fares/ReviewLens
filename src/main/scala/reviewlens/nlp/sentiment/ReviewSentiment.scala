package reviewlens.nlp.sentiment

import java.util.Locale

import com.johnsnowlabs.nlp.DocumentAssembler
import com.johnsnowlabs.nlp.annotators.Tokenizer
import com.johnsnowlabs.nlp.annotators.classifier.dl.DistilBertForSequenceClassification
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Reusable Spark NLP classifier for whole-review sentiment. The live pipeline sends
  * usable reviews here only when T5 retains no feature opinion. The Amazon model
  * supplies one general positive or negative label, with no feature attribution.
  */
final class ReviewSentiment private (
    val modelName: String,
    val labels: Vector[String],
    val engine: String,
    val savedMaxLength: Int,
    val maxLength: Int,
    val caseSensitive: Boolean,
    private val allowedLabels: Set[String],
    private val pipeline: PipelineModel
) {
  /** Adds prediction and routing columns to cleaned reviews with language_code. */
  def transform(reviews: DataFrame): DataFrame = scoreReviews(reviews, assumeEnglish = false)

  /** Scores the live pipeline's selected rows under its English-input assumption. */
  private[nlp] def transformAssumingEnglish(reviews: DataFrame): DataFrame =
    scoreReviews(reviews, assumeEnglish = true)

  private def scoreReviews(reviews: DataFrame, assumeEnglish: Boolean): DataFrame = {
    val present = when(col("nlp_text").isNull || length(trim(col("nlp_text"))) === 0, "empty_text")
    val route = (if (assumeEnglish) present else present
      .when(col("language_code").isNull || col("language_code") === "uncertain", "uncertain_language")
      .when(col("language_code") =!= "eng", "unsupported_language")).otherwise("eligible")
    // Keep the model's confidence when present and valid. Missing metadata remains null.
    val score = udf((label: String, metadata: Map[String, String]) =>
      Option(metadata).flatMap(_.get(label)).flatMap(_.toDoubleOption)
        .filter(value => value.isFinite && value >= 0 && value <= 1).map(Double.box).orNull)
    val supportedLabels = allowedLabels
    val canonical = udf((label: String) => Option(label)
      .map(_.toLowerCase(Locale.ROOT)).filter(supportedLabels).orNull)

    // Spark NLP stages add annotations while preserving the original columns and rows.
    // A missing or unsupported model label becomes an inference failure on eligible
    // rows. Exceptions from the Spark inference job are handled by FeedbackPipeline.
    val input = reviews.withColumn("_sent_route", route)
      .withColumn("_sent_input", when(col("_sent_route") === "eligible", col("nlp_text")))
    val result = pipeline.transform(input)
      .withColumn("sentiment_raw_label", expr("try_element_at(_sent_categories, 1).result"))
      .withColumn("sentiment_metadata", expr("try_element_at(_sent_categories, 1).metadata"))
      .withColumn("sentiment_label", canonical(col("sentiment_raw_label")))
      .withColumn("sentiment_score", score(col("sentiment_raw_label"), col("sentiment_metadata")))
      .withColumn("sentiment_model", lit(modelName))
      .withColumn("sentiment_token_count", when(col("_sent_route") === "eligible", size(col("_sent_tokens"))))
      .withColumn("sentiment_truncation",
        when(col("_sent_route") =!= "eligible", "not_scored")
          .when(col("sentiment_token_count") > maxLength, "over_tokenizer_limit")
          .otherwise("wordpiece_length_not_measured"))
      .withColumn("sentiment_status",
        when(col("_sent_route") =!= "eligible", col("_sent_route"))
          .when(col("sentiment_label").isNull, "inference_failure")
          .otherwise("scored"))

    result.drop("_sent_route", "_sent_input", "_sent_doc", "_sent_tokens", "_sent_categories")
  }
}

object ReviewSentiment {
  val Amazon = "distilbert_base_uncased_finetuned_sentiment_amazon"
  private val BinaryLabels = Set("positive", "negative")

  /** Initializes the finalized English sentiment model once for reuse across DataFrames. */
  def load(exampleSchema: DataFrame, localModel: Option[String] = None): ReviewSentiment =
    initialize(exampleSchema, Amazon, localModel, BinaryLabels, caseSensitive = Some(false))

  // Reproduce the previous evaluation settings without changing the production entry point.
  private[nlp] def loadForEvaluation(exampleSchema: DataFrame, modelName: String,
      localModel: Option[String], allowedLabels: Set[String]): ReviewSentiment =
    initialize(exampleSchema, modelName, localModel, allowedLabels, caseSensitive = None)

  private def initialize(exampleSchema: DataFrame, modelName: String, localModel: Option[String],
      allowedLabels: Set[String], caseSensitive: Option[Boolean]): ReviewSentiment = {
    val model = localModel.fold(DistilBertForSequenceClassification.pretrained(modelName, "en"))(
      DistilBertForSequenceClassification.load)
    val savedMaxLength = model.getMaxSentenceLength
    val labels = model.getClasses.toVector.sorted
    require(labels.size == allowedLabels.size &&
      labels.map(_.toLowerCase(Locale.ROOT)).toSet == allowedLabels,
      s"Unexpected label vocabulary for $modelName: $labels")

    // Match the uncased Amazon checkpoint. Spark NLP's token count is recorded
    // separately because it does not measure the classifier's internal wordpieces.
    caseSensitive.foreach(model.setCaseSensitive)
    val maxLength = 512
    model.setInputCols("_sent_doc", "_sent_tokens").setOutputCol("_sent_categories")
      .setBatchSize(4).setMaxSentenceLength(maxLength).setCoalesceSentences(false)
    val document = new DocumentAssembler().setInputCol("_sent_input").setOutputCol("_sent_doc")
    val tokenizer = new Tokenizer().setInputCols("_sent_doc").setOutputCol("_sent_tokens")
    // Assemble the stages on an empty example schema so initialization needs no reviews.
    val schema = exampleSchema.limit(0).withColumn("_sent_input", lit(null).cast("string"))
    val pipeline = new Pipeline().setStages(Array(document, tokenizer, model)).fit(schema)
    new ReviewSentiment(modelName, labels, model.getEngine, savedMaxLength, maxLength,
      model.getCaseSensitive, allowedLabels, pipeline)
  }
}
