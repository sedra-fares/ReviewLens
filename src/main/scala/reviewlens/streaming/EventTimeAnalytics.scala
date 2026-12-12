
package reviewlens.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object EventTimeAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens Event-Time Exploration")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val inputPath = sys.env.getOrElse(
        "PRODUCER_DATA_PATH",
        "data/processed/reviews_selected.jsonl"
      )

      val reviews = spark.read
        .schema(ReviewSchema.schema)
        .json(inputPath)
        .cache()

      println("\n=== 1. Event-Time Overview ===")

      reviews.agg(
        count("*").as("total_reviews"),
        countDistinct("parent_asin").as("total_products"),
        min("review_datetime").as("earliest_review"),
        max("review_datetime").as("latest_review"),
        count(
          when(col("review_datetime").isNull, 1)
        ).as("null_timestamps")
      ).show(false)

      println("\n=== 2. Reviews per Year ===")

      reviews
        .groupBy(year(col("review_datetime")).as("year"))
        .count()
        .orderBy("year")
        .show(30, false)

      println("\n=== 3. Monthly Review Distribution ===")

      val monthlyCounts = reviews
        .groupBy(
          date_trunc("month", col("review_datetime"))
            .as("month")
        )
        .count()

      monthlyCounts
        .select("count")
        .summary("count", "min", "25%", "50%",
          "75%", "max", "mean")
        .show(false)

      println("\n=== 4. Product-Level Monthly Activity ===")

      val productMonthlyCounts = reviews
        .groupBy(
          col("parent_asin"),
          date_trunc("month", col("review_datetime"))
            .as("month")
        )
        .count()

      productMonthlyCounts
        .select("count")
        .summary("count", "min", "25%", "50%",
          "75%", "max", "mean")
        .show(false)

      println("\n=== 5. Consecutive Event-Time Gaps ===")

      val chronologicalWindow = Window.orderBy(
        col("review_datetime"),
        col("review_id")
      )

      val gaps = reviews
        .filter(col("review_datetime").isNotNull)
        .withColumn(
          "previous_timestamp",
          lag("review_datetime", 1)
            .over(chronologicalWindow)
        )
        .withColumn(
          "gap_hours",
          (
            unix_millis(col("review_datetime")) -
              unix_millis(col("previous_timestamp"))
            ) / 3600000.0
        )
        .filter(col("gap_hours").isNotNull)

      gaps
        .select("gap_hours")
        .summary("count", "min", "50%", "75%",
          "95%", "99%", "max", "mean")
        .show(false)
      println("\n=== 6. Product-Level Window Comparison ===")

      Seq("7 days", "30 days", "90 days").foreach { duration =>

        println(s"\n--- Window Duration: $duration ---")

        val windowCounts = reviews
          .filter(col("review_datetime").isNotNull)
          .groupBy(
            window(col("review_datetime"), duration),
            col("parent_asin")
          )
          .agg(
            count("*").as("review_count")
          )

        windowCounts
          .select("review_count")
          .summary(
            "count",
            "min",
            "25%",
            "50%",
            "75%",
            "max",
            "mean"
          )
          .show(false)

        windowCounts
          .agg(
            count("*").as("total_windows"),

            count(
              when(col("review_count") < 5, 1)
            ).as("windows_below_5_reviews"),

            count(
              when(col("review_count") >= 10, 1)
            ).as("windows_with_10_or_more_reviews"),

            round(
              avg(
                when(col("review_count") >= 10, 100.0)
                  .otherwise(0.0)
              ),
              2
            ).as("percentage_with_10_or_more")
          )
          .show(false)
      }
      reviews.unpersist()

    } finally {
      spark.stop()
    }
  }
}
