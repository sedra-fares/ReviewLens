
package reviewlens.analytics

import org.apache.spark.sql.SparkSession
import reviewlens.streaming.ReviewSchema

object SparkSQLAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens-SparkSQL-Analytics")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val inputPath = sys.env.getOrElse(
        "SPARKSQL_INPUT_PATH",
        "data/processed/reviews_selected.jsonl"
      )

      val outputPath = sys.env.getOrElse(
        "SPARKSQL_OUTPUT_PATH",
        "data/analytics/spark_sql_results"
      )

      // Read selected and validated reviews
      val reviewsDF = spark.read
        .schema(ReviewSchema.schema)
        .json(inputPath)

      reviewsDF.createOrReplaceTempView("reviews")

      // Exact product-level analytics using parent_asin
      val productAnalytics = spark.sql(
        """
          SELECT
            parent_asin,
            COUNT(review_id) AS exact_review_count,
            COUNT(DISTINCT user_id) AS exact_distinct_reviewers,
            ROUND(AVG(rating), 2) AS average_rating
          FROM reviews
          GROUP BY parent_asin
          ORDER BY exact_review_count DESC
        """
      )

      // Exact rating distribution
      val ratingDistribution = spark.sql(
        """
          SELECT
            rating,
            COUNT(*) AS exact_rating_count
          FROM reviews
          GROUP BY rating
          ORDER BY rating
        """
      )

      // Display results
      println("===== Exact Product Analytics =====")
      productAnalytics.show(20, truncate = false)

      println("===== Exact Rating Distribution =====")
      ratingDistribution.show(truncate = false)

      // Save product analytics
      productAnalytics.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/product_analytics")

      // Save rating distribution
      ratingDistribution.write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/rating_distribution")

      println(s"Analytics results saved to: $outputPath")

    } finally {
      spark.stop()
    }
  }
}
