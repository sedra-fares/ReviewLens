
package reviewlens.analytics

import java.io.ByteArrayInputStream

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.util.sketch.CountMinSketch

object CountMinSketchAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens-CountMinSketch-Feedback-Analytics")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val outputPath = sys.env.getOrElse(
        "CMS_OUTPUT_PATH",
        "data/analytics/cms_feedback_results"
      )

      val feedbackDF =
        FeedbackAnalyticsSupport.normalizedFeedback(
          FeedbackAnalyticsSupport.readFeedback(spark)
        )

      // Keep only feature-specific feedback
      val featureFeedback =
        FeedbackAnalyticsSupport
          .featureFeedback(feedbackDF)
          .withColumn(
            "cms_key",
            concat_ws(
              "\u001f",
              col("parent_asin"),
              col("feature_normalized"),
              col("sentiment_normalized")
            )
          )

      // Exact frequency per product + feature + sentiment
      val exactCounts = featureFeedback
        .groupBy(
          "parent_asin",
          "feature_normalized",
          "sentiment_normalized",
          "cms_key"
        )
        .agg(
          count("feedback_id")
            .alias("exact_feedback_count")
        )

      // Build CMS distributedly using Spark's aggregate function
      val sketchBytes = featureFeedback
        .agg(
          count_min_sketch(
            col("cms_key"),
            lit(0.001),
            lit(0.99),
            lit(42)
          ).alias("cms_bytes")
        )
        .head()
        .getAs[Array[Byte]]("cms_bytes")

      // Broadcast only the compact serialized sketch
      val broadcastSketch =
        spark.sparkContext.broadcast(sketchBytes)

      val resultSchema = StructType(
        Seq(
          StructField(
            "parent_asin",
            StringType,
            nullable = false
          ),
          StructField(
            "feature_normalized",
            StringType,
            nullable = false
          ),
          StructField(
            "sentiment",
            StringType,
            nullable = false
          ),
          StructField(
            "exact_feedback_count",
            LongType,
            nullable = false
          ),
          StructField(
            "cms_estimated_count",
            LongType,
            nullable = false
          ),
          StructField(
            "signed_error",
            LongType,
            nullable = false
          ),
          StructField(
            "absolute_error",
            LongType,
            nullable = false
          ),
          StructField(
            "relative_error",
            DoubleType,
            nullable = false
          )
        )
      )

      // Estimate each group from the same CMS
      val resultsRDD = exactCounts
        .select(
          "parent_asin",
          "feature_normalized",
          "sentiment_normalized",
          "exact_feedback_count",
          "cms_key"
        )
        .rdd
        .mapPartitions { rows =>

          val sketch = CountMinSketch.readFrom(
            new ByteArrayInputStream(
              broadcastSketch.value
            )
          )

          rows.map { row =>

            val product = row.getString(0)
            val feature = row.getString(1)
            val sentiment = row.getString(2)
            val exact = row.getLong(3)
            val key = row.getString(4)

            val estimated = sketch.estimateCount(key)

            val signedError = estimated - exact
            val absoluteError = math.abs(signedError)

            val relativeError =
              if (exact == 0L) {
                0.0
              } else {
                absoluteError.toDouble / exact.toDouble
              }

            Row(
              product,
              feature,
              sentiment,
              exact,
              estimated,
              signedError,
              absoluteError,
              relativeError
            )
          }
        }

      val cmsResultsDF =
        spark.createDataFrame(
          resultsRDD,
          resultSchema
        )

      // Evaluation metrics
      val evaluationDF = cmsResultsDF.agg(
        avg("absolute_error").alias("MAE"),
        avg("relative_error").alias("MRE"),
        max("absolute_error")
          .alias("Max_Absolute_Error"),
        count(lit(1))
          .alias("Product_Feature_Sentiment_Groups_Evaluated")
      )

      println(
        "===== Count-Min Sketch Feedback Frequency Results ====="
      )

      cmsResultsDF
        .orderBy(col("exact_feedback_count").desc)
        .show(30, truncate = false)

      println("===== CMS Evaluation Metrics =====")
      evaluationDF.show(truncate = false)

      // Save results locally
      cmsResultsDF.write
        .mode("overwrite")
        .option("header", "true")
        .csv(outputPath)

      evaluationDF.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/evaluation_metrics")

      println(
        s"CMS feedback analytics saved locally to: $outputPath"
      )

      // Upload results to MongoDB GridFS
      GridFSAnalyticsWriter.uploadCsvDirectory(
        outputPath,
        "cms_feedback_results"
      )
      // Upload CMS Reviews results and evaluation metrics
      GridFSAnalyticsWriter.uploadCsvDirectory(
        "data/analytics/cms_results",
        "cms_results"
      )

      println("CMS Reviews analytics uploaded to MongoDB GridFS")

      println("CMS analytics uploaded to MongoDB GridFS")

    } finally {
      spark.stop()
    }
  }
}
