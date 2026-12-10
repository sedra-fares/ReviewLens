
package reviewlens.analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{avg, count, lit, max}
import org.apache.spark.util.sketch.CountMinSketch
import reviewlens.streaming.ReviewSchema

object CountMinSketchAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens-CountMinSketch-Analytics")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val inputPath = sys.env.getOrElse(
        "SPARKSQL_INPUT_PATH",
        "data/processed/reviews_selected.jsonl"
      )

      val outputPath = sys.env.getOrElse(
        "CMS_OUTPUT_PATH",
        "data/analytics/cms_results"
      )

      val reviewsDF = spark.read
        .schema(ReviewSchema.schema)
        .json(inputPath)

      // Exact product review counts using parent_asin
      val exactCounts = reviewsDF
        .filter("parent_asin IS NOT NULL")
        .groupBy("parent_asin")
        .count()
        .withColumnRenamed("count", "exact_review_count")

      // Create Count-Min Sketch
      val cms = CountMinSketch.create(0.001, 0.99, 42)

      // Add each review's product identifier to the sketch
      reviewsDF
        .select("parent_asin")
        .collect()
        .foreach { row =>
          val parentAsin = row.getString(0)

          if (parentAsin != null) {
            cms.addString(parentAsin)
          }
        }

      // Estimate review frequency for each product
      val products = exactCounts.collect()

      val cmsResults = products.map { row =>

        val parentAsin = row.getString(0)
        val exactCount = row.getLong(1)

        val estimatedCount = cms
          .estimateCount(parentAsin)
          .toLong

        val signedError = estimatedCount - exactCount

        val absoluteError = math.abs(signedError)

        val relativeError =
          if (exactCount == 0) 0.0
          else absoluteError.toDouble / exactCount

        (
          parentAsin,
          exactCount,
          estimatedCount,
          signedError,
          absoluteError,
          relativeError
        )
      }

      import spark.implicits._

      val cmsResultsDF = cmsResults.toSeq.toDF(
        "parent_asin",
        "exact_review_count",
        "cms_estimated_count",
        "signed_error",
        "absolute_error",
        "relative_error"
      )

      // Display CMS Results
      println("===== Count-Min Sketch Results =====")

      cmsResultsDF
        .orderBy($"exact_review_count".desc)
        .show(20, truncate = false)

      // CMS Evaluation Metrics
      val evaluationDF = cmsResultsDF.agg(
        avg("absolute_error").alias("MAE"),
        avg("relative_error").alias("MRE"),
        max("absolute_error").alias("Max_Absolute_Error"),
        count(lit(1)).alias("Products_Evaluated")
      )

      println("===== CMS Evaluation Metrics =====")

      evaluationDF.show(truncate = false)

      // Save CMS Results
      cmsResultsDF.write
        .mode("overwrite")
        .option("header", "true")
        .csv(outputPath)

      println(s"CMS results saved to: $outputPath")

      // Save Evaluation Metrics
      val evaluationPath = s"$outputPath/evaluation_metrics"

      evaluationDF.write
        .mode("overwrite")
        .option("header", "true")
        .csv(evaluationPath)

      println(s"CMS evaluation metrics saved to: $evaluationPath")

    } finally {
      spark.stop()
    }
  }
}
