
package reviewlens.analytics

import org.apache.spark.sql.SparkSession
import java.nio.file.{Files, Path, StandardCopyOption}
import org.mongodb.scala.MongoClient
import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import scala.util.Using
import org.apache.spark.sql.functions._

object SparkSQLAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens-SparkSQL-Feedback-Analytics")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    implicit val ec: ExecutionContext = ExecutionContext.global
    try Using.resource(MongoClient(sys.env("MONGODB_URI"))) { mongo =>

      val outputPath = sys.env.getOrElse(
        "SPARKSQL_OUTPUT_PATH",
        FeedbackSnapshot.DefaultOutput
      )

      val manifest = Path.of(outputPath).resolve(FeedbackSnapshot.Manifest)
      Files.deleteIfExists(manifest)
      val before = Await.result(FeedbackSnapshot.fingerprint(mongo, sys.env), 300.seconds)
      val feedbackDF =
        FeedbackAnalyticsSupport.normalizedFeedback(
          FeedbackAnalyticsSupport.readFeedback(spark)
        ).cache()

      feedbackDF.createOrReplaceTempView("feedback")

      // Total feedback count and distinct users/reviews
      val totalFeedback = spark.sql(
        """
          SELECT
            COUNT(feedback_id) AS total_feedback_count,
            COUNT(DISTINCT review_id) AS reviews_with_feedback,
            COUNT(DISTINCT user_id) AS distinct_users
          FROM feedback
        """
      )

      // Overall sentiment distribution
      val overallSentiment = spark.sql(
        """
          SELECT
            sentiment_normalized AS sentiment,
            COUNT(feedback_id) AS feedback_count
          FROM feedback
          GROUP BY sentiment_normalized
          ORDER BY feedback_count DESC
        """
      )

      // Feature-specific feedback:
      // product + normalized feature + sentiment
      val featureSentimentByProduct =
        FeedbackAnalyticsSupport
          .featureFeedback(feedbackDF)
          .groupBy(
            "parent_asin",
            "feature_normalized",
            "sentiment_normalized"
          )
          .agg(
            count("feedback_id").alias("feedback_count")
          )
          .withColumnRenamed(
            "sentiment_normalized",
            "sentiment"
          )
          .orderBy(col("feedback_count").desc)

      // General feedback:
      // product + sentiment
      val generalSentimentByProduct =
        FeedbackAnalyticsSupport
          .generalFeedback(feedbackDF)
          .groupBy(
            "parent_asin",
            "sentiment_normalized"
          )
          .agg(
            count("feedback_id").alias("feedback_count")
          )
          .withColumnRenamed(
            "sentiment_normalized",
            "sentiment"
          )
          .orderBy(col("feedback_count").desc)

      // Feedback type counts
      val feedbackTypeCounts = feedbackDF
        .groupBy("feedback_type_normalized")
        .agg(
          count("feedback_id").alias("feedback_count")
        )
        .withColumnRenamed(
          "feedback_type_normalized",
          "feedback_type"
        )
        .orderBy(col("feedback_count").desc)

      println("===== Total Feedback Summary =====")
      totalFeedback.show(truncate = false)

      println("===== Overall Sentiment Distribution =====")
      overallSentiment.show(truncate = false)

      println(
        "===== Feature Feedback: Product x Feature x Sentiment ====="
      )
      featureSentimentByProduct.show(30, truncate = false)

      println(
        "===== General Feedback: Product x Sentiment ====="
      )
      generalSentimentByProduct.show(30, truncate = false)

      println("===== Feedback Type Counts =====")
      feedbackTypeCounts.show(truncate = false)

      // Save outputs
      totalFeedback.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/total_feedback")

      overallSentiment.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/overall_sentiment")

      featureSentimentByProduct.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/feature_sentiment_by_product")

      generalSentimentByProduct.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/general_sentiment_by_product")

      feedbackTypeCounts.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/feedback_type_counts")

      println(
        s"Spark SQL feedback analytics saved to: $outputPath"
      )


      println("Spark SQL analytics uploaded to MongoDB GridFS")

      val after = Await.result(FeedbackSnapshot.fingerprint(mongo, sys.env), 90.seconds)
      require(before == after, "Feedback changed during Spark SQL export")
      val staged = Files.createTempFile(manifest.getParent, ".feedback-snapshot-", ".tmp")
      try {
        Files.writeString(staged, before + "\n")
        Files.move(staged, manifest, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      } finally Files.deleteIfExists(staged)
      feedbackDF.unpersist()
    // Upload Spark SQL analytics to MongoDB GridFS
    GridFSAnalyticsWriter.uploadCsvDirectory(
      s"$outputPath/total_feedback",
      "sparksql_total_feedback"
    )

    GridFSAnalyticsWriter.uploadCsvDirectory(
      s"$outputPath/overall_sentiment",
      "sparksql_overall_sentiment"
    )

    GridFSAnalyticsWriter.uploadCsvDirectory(
      s"$outputPath/feature_sentiment_by_product",
      "sparksql_feature_sentiment_by_product"
    )

    GridFSAnalyticsWriter.uploadCsvDirectory(
      s"$outputPath/general_sentiment_by_product",
      "sparksql_general_sentiment_by_product"
    )

    GridFSAnalyticsWriter.uploadCsvDirectory(
      s"$outputPath/feedback_type_counts",
      "sparksql_feedback_type_counts"
    )

    println("Spark SQL analytics uploaded to MongoDB GridFS")

    feedbackDF.unpersist()

    } finally {
      spark.stop()
    }
  }
}
