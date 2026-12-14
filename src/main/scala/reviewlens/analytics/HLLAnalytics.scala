
package reviewlens.analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object HLLAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens-HLL-Feedback-Analytics")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val outputPath = sys.env.getOrElse(
        "HLL_OUTPUT_PATH",
        "data/analytics/hll_feedback_results"
      )

      val feedbackDF =
        FeedbackAnalyticsSupport
          .normalizedFeedback(
            FeedbackAnalyticsSupport.readFeedback(spark)
          )
          .filter(
            col("user_id").isNotNull &&
              trim(col("user_id")) =!= ""
          )

      // Feature-specific feedback
      val featureFeedback =
        FeedbackAnalyticsSupport.featureFeedback(
          feedbackDF
        )

      val featureHllResults =
        featureFeedback
          .groupBy(
            "parent_asin",
            "feature_normalized",
            "sentiment_normalized"
          )
          .agg(
            countDistinct("user_id")
              .alias("exact_distinct_users"),

            approx_count_distinct(
              "user_id",
              0.05
            ).alias("hll_estimated_users")
          )
          .withColumnRenamed(
            "sentiment_normalized",
            "sentiment"
          )
          .withColumn(
            "signed_error",
            col("hll_estimated_users") -
              col("exact_distinct_users")
          )
          .withColumn(
            "absolute_error",
            abs(col("signed_error"))
          )
          .withColumn(
            "relative_error",
            when(
              col("exact_distinct_users") === 0,
              lit(0.0)
            ).otherwise(
              col("absolute_error").cast("double") /
                col("exact_distinct_users")
            )
          )

      // General feedback
      val generalFeedback =
        FeedbackAnalyticsSupport.generalFeedback(
          feedbackDF
        )

      val generalHllResults =
        generalFeedback
          .groupBy(
            "parent_asin",
            "sentiment_normalized"
          )
          .agg(
            countDistinct("user_id")
              .alias("exact_distinct_users"),

            approx_count_distinct(
              "user_id",
              0.05
            ).alias("hll_estimated_users")
          )
          .withColumnRenamed(
            "sentiment_normalized",
            "sentiment"
          )
          .withColumn(
            "signed_error",
            col("hll_estimated_users") -
              col("exact_distinct_users")
          )
          .withColumn(
            "absolute_error",
            abs(col("signed_error"))
          )
          .withColumn(
            "relative_error",
            when(
              col("exact_distinct_users") === 0,
              lit(0.0)
            ).otherwise(
              col("absolute_error").cast("double") /
                col("exact_distinct_users")
            )
          )

      // Feature feedback evaluation
      val featureEvaluation =
        featureHllResults.agg(
          avg("absolute_error").alias("MAE"),
          avg("relative_error").alias("MRE"),
          max("absolute_error")
            .alias("Max_Absolute_Error"),
          count(lit(1))
            .alias(
              "Product_Feature_Sentiment_Groups_Evaluated"
            )
        )

      // General feedback evaluation
      val generalEvaluation =
        generalHllResults.agg(
          avg("absolute_error").alias("MAE"),
          avg("relative_error").alias("MRE"),
          max("absolute_error")
            .alias("Max_Absolute_Error"),
          count(lit(1))
            .alias(
              "Product_Sentiment_Groups_Evaluated"
            )
        )

      println(
        "===== HLL: Feature Feedback Distinct Users ====="
      )

      featureHllResults
        .orderBy(col("exact_distinct_users").desc)
        .show(30, truncate = false)

      println(
        "===== HLL: General Feedback Distinct Users ====="
      )

      generalHllResults
        .orderBy(col("exact_distinct_users").desc)
        .show(30, truncate = false)

      println("===== HLL Feature Evaluation =====")
      featureEvaluation.show(truncate = false)

      println("===== HLL General Evaluation =====")
      generalEvaluation.show(truncate = false)

      // Save feature results
      featureHllResults.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/feature_feedback")

      featureEvaluation.write
        .mode("overwrite")
        .option("header", "true")
        .csv(
          s"$outputPath/feature_feedback/evaluation_metrics"
        )

      // Save general results
      generalHllResults.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/general_feedback")

      generalEvaluation.write
        .mode("overwrite")
        .option("header", "true")
        .csv(
          s"$outputPath/general_feedback/evaluation_metrics"
        )

      println(
        s"HLL feedback analytics saved locally to: $outputPath"
      )

      // Upload feature feedback results and evaluation metrics
      GridFSAnalyticsWriter.uploadCsvDirectory(
        s"$outputPath/feature_feedback",
        "hll_feature_feedback"
      )

      // Upload general feedback results and evaluation metrics
      GridFSAnalyticsWriter.uploadCsvDirectory(
        s"$outputPath/general_feedback",
        "hll_general_feedback"
      )

      println("HLL analytics uploaded to MongoDB GridFS")

    } finally {
      spark.stop()
    }
  }
}
