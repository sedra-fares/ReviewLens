
package reviewlens.analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import reviewlens.streaming.ReviewSchema

object HLLAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens-HLL-Analytics")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val inputPath = sys.env.getOrElse(
        "SPARKSQL_INPUT_PATH",
        "data/processed/reviews_selected.jsonl"
      )

      val outputPath = sys.env.getOrElse(
        "HLL_OUTPUT_PATH",
        "data/analytics/hll_results"
      )

      val reviewsDF = spark.read
        .schema(ReviewSchema.schema)
        .json(inputPath)

      // Exact and approximate distinct reviewers per product
      val hllResultsDF = reviewsDF
        .filter("parent_asin IS NOT NULL AND user_id IS NOT NULL")
        .groupBy("parent_asin")
        .agg(
          countDistinct("user_id")
            .alias("exact_distinct_reviewers"),

          approx_count_distinct("user_id", 0.05)
            .alias("hll_estimated_reviewers")
        )

      // Calculate evaluation errors
      val resultsWithErrorsDF = hllResultsDF
        .withColumn(
          "signed_error",
          col("hll_estimated_reviewers") -
            col("exact_distinct_reviewers")
        )
        .withColumn(
          "absolute_error",
          abs(col("signed_error"))
        )
        .withColumn(
          "relative_error",
          when(
            col("exact_distinct_reviewers") === 0,
            lit(0.0)
          ).otherwise(
            col("absolute_error").cast("double") /
              col("exact_distinct_reviewers")
          )
        )

      // Display HLL Results
      println("===== HyperLogLog Results =====")

      resultsWithErrorsDF
        .orderBy(col("exact_distinct_reviewers").desc)
        .show(20, truncate = false)

      // HLL Evaluation Metrics
      val evaluationDF = resultsWithErrorsDF.agg(
        avg("absolute_error").alias("MAE"),
        avg("relative_error").alias("MRE"),
        max("absolute_error").alias("Max_Absolute_Error"),
        count(lit(1)).alias("Products_Evaluated")
      )

      println("===== HLL Evaluation Metrics =====")

      evaluationDF.show(truncate = false)

      // Save HLL Results
      resultsWithErrorsDF.write
        .mode("overwrite")
        .option("header", "true")
        .csv(outputPath)

      println(s"HLL results saved to: $outputPath")

      // Save Evaluation Metrics
      val evaluationPath = s"$outputPath/evaluation_metrics"

      evaluationDF.write
        .mode("overwrite")
        .option("header", "true")
        .csv(evaluationPath)

      println(s"HLL evaluation metrics saved to: $evaluationPath")

    } finally {
      spark.stop()
    }
  }
}
