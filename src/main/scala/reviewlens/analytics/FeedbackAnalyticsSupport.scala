
package reviewlens.analytics

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object FeedbackAnalyticsSupport {

  def readFeedback(spark: SparkSession): DataFrame = {

    val uri = sys.env.getOrElse(
      "MONGODB_URI",
      throw new IllegalArgumentException(
        "MONGODB_URI environment variable is required"
      )
    )

    val database = sys.env.getOrElse(
      "MONGODB_DATABASE",
      "reviewlens"
    )

    val collection = sys.env.getOrElse(
      "MONGODB_FEEDBACK_COLLECTION",
      "feedback"
    )

    spark.read
      .format("mongodb")
      .option("connection.uri", uri)
      .option("database", database)
      .option("collection", collection)
      .load()
  }

  def normalizedFeedback(df: DataFrame): DataFrame = {

    df.withColumn(
        "sentiment_normalized",
        lower(trim(col("sentiment")))
      )
      .withColumn(
        "feedback_type_normalized",
        lower(trim(col("feedback_type")))
      )
      .filter(
        col("feedback_id").isNotNull &&
          col("parent_asin").isNotNull
      )
  }

  def featureFeedback(df: DataFrame): DataFrame = {

    df.filter(
      col("feedback_type_normalized") =!= "general" &&
        col("feature_normalized").isNotNull &&
        trim(col("feature_normalized")) =!= ""
    )
  }

  def generalFeedback(df: DataFrame): DataFrame = {

    df.filter(
      col("feedback_type_normalized") === "general"
    )
  }
}
