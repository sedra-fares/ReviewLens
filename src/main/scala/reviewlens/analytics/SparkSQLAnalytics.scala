
package reviewlens.analytics

import org.apache.spark.sql.SparkSession
import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, StandardCopyOption}
import java.nio.file.StandardOpenOption.{CREATE, WRITE}
import org.mongodb.scala.MongoClient
import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import scala.util.Using
import org.apache.spark.sql.functions._

object SparkSQLAnalytics {

  def main(args: Array[String]): Unit = {
    val root = Files.createDirectories(Path.of(sys.env.getOrElse(
      "SPARKSQL_OUTPUT_PATH", FeedbackSnapshot.DefaultOutput)))
    Using.resource(FileChannel.open(root.resolve(".spark-sql-export.lock"), CREATE, WRITE)) { channel =>
      Using.resource(Option(channel.tryLock()).getOrElse(
        throw new IllegalStateException("Another Spark SQL export is using this output directory."))) { _ =>
        runExport(root)
      }
    }
  }

  private def runExport(root: Path): Unit = {
    val outputPath = root.toString
    val spark = SparkSession.builder()
      .appName("ReviewLens-SparkSQL-Feedback-Analytics")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    implicit val ec: ExecutionContext = ExecutionContext.global
    try Using.resource(MongoClient(sys.env("MONGODB_URI"))) { mongo =>

      val manifest = root.resolve(FeedbackSnapshot.Manifest)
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


      val after = Await.result(FeedbackSnapshot.fingerprint(mongo, sys.env), 90.seconds)
      require(before == after, "Feedback changed during Spark SQL export")

      // Keep the dashboard's existing publication separate from immutable reporting snapshots.
      SparkSqlSnapshot.Groups.foreach { group =>
        GridFSAnalyticsWriter.uploadCsvDirectory(s"$outputPath/$group", s"sparksql_$group")
      }
      val snapshot = SparkSqlSnapshot.usingStore(sys.env) { store =>
        SparkSqlSnapshot.publish(store, root, before) {
          val latest = Await.result(FeedbackSnapshot.fingerprint(mongo, sys.env), 90.seconds)
          require(before == latest, "Feedback changed during Spark SQL GridFS publication")
        }
      }

      val staged = Files.createTempFile(manifest.getParent, ".feedback-snapshot-", ".tmp")
      try {
        Files.writeString(staged, before + "\n")
        Files.move(staged, manifest, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      } finally Files.deleteIfExists(staged)
      println(s"Spark SQL GridFS snapshot published: $snapshot")
      feedbackDF.unpersist()

    } finally {
      spark.stop()
    }
  }
}
