
package reviewlens.analytics

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object FeedbackAnalyticsSupport {

  private[analytics] val FeatureKeys = Seq("parent_asin", "feature_normalized", "sentiment_normalized")
  private[analytics] val GeneralKeys = Seq("parent_asin", "sentiment_normalized")
  private[analytics] val CmsKeys = FeatureKeys :+ "cms_key"
  private[analytics] val CmsEpsilon = 0.001
  private[analytics] val CmsConfidence = 0.99
  private[analytics] val CmsSeed = 42
  private[analytics] val HllRelativeSD = 0.05

  private[analytics] def cmsFeedback(df: DataFrame): DataFrame =
    featureFeedback(df).withColumn("cms_key",
      concat_ws("\u001f", FeatureKeys.map(col): _*))

  private[analytics] def cmsExactCount: Column = count("feedback_id")

  private[analytics] def cmsSketch(df: DataFrame): Array[Byte] =
    df.agg(count_min_sketch(col("cms_key"), lit(CmsEpsilon), lit(CmsConfidence), lit(CmsSeed))
      .alias("cms_bytes")).head().getAs[Array[Byte]]("cms_bytes")

  private[analytics] def hllFeedback(df: DataFrame): DataFrame =
    df.filter(col("user_id").isNotNull && trim(col("user_id")) =!= "")

  private[analytics] def hllExactCount: Column = countDistinct("user_id")
  private[analytics] def hllEstimatedCount: Column = approx_count_distinct("user_id", HllRelativeSD)

  def readFeedback(spark: SparkSession): DataFrame = {

    val uri = sys.env.getOrElse(
      "MONGODB_URI",
      throw new IllegalArgumentException(
        "MONGODB_URI environment variable is required"
      )
    )

    val database = FeedbackSnapshot.database(sys.env)
    val collection = FeedbackSnapshot.collection(sys.env)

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
