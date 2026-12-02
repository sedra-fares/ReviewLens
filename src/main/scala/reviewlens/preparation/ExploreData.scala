
package reviewlens.preparation

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ExploreData {

  def main(args: Array[String]): Unit = {

    // 1. Create a local Spark session
    val spark = SparkSession.builder()
      .appName("ReviewLens - Dataset Exploration")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {
      // 2. Load raw reviews
      val path = "data/raw/electronics_sample.jsonl"

      val df = spark.read.json(path).cache()

      // 3. Dataset dimensions
      println("\n===== Dataset Shape =====")
      println(s"Rows: ${df.count()}")
      println(s"Columns: ${df.columns.length}")

      // 4. Column names and types
      println("\n===== Columns =====")
      println(df.columns.mkString(", "))

      println("\n===== Data Types =====")
      df.printSchema()

      // 5. Missing values
      println("\n===== Missing Values =====")
      df.select(
        df.columns.map { columnName =>
          sum(
            when(col(columnName).isNull, 1).otherwise(0)
          ).alias(columnName)
        }: _*
      ).show(false)

      // 6. Empty review texts
      println("\n===== Empty Review Texts =====")
      val emptyTexts = df.filter(
        col("text").isNull ||
          length(trim(col("text"))) === 0
      ).count()
      println(emptyTexts)

      // 7. Duplicate reviews
      println("\n===== Duplicate Reviews =====")
      val duplicateCount = df.count() -
        df.dropDuplicates(
          Seq("user_id", "asin", "timestamp", "text")
        ).count()
      println(duplicateCount)

      // 8. Rating distribution
      println("\n===== Rating Distribution =====")
      df.groupBy("rating")
        .count()
        .orderBy("rating")
        .show(false)

      // 9. Dataset diversity
      println("\n===== Dataset Diversity =====")
      println(
        s"Unique customers: ${df.select("user_id").distinct().count()}"
      )
      println(
        s"Unique products: ${df.select("asin").distinct().count()}"
      )
      println(
        s"Unique parent products: ${df.select("parent_asin").distinct().count()}"
      )

      // 10. Review date range (timestamps are milliseconds)
      val dated = df.withColumn(
        "event_time",
        timestamp_millis(col("timestamp"))
      )

      // Check for invalid or missing timestamps
      val invalidTimestamps = dated.filter(
        col("timestamp").isNull ||
          col("timestamp") < 0 ||
          col("event_time").isNull
      ).count()

      println("\n===== Invalid Timestamps =====")
      println(invalidTimestamps)

      println("\n===== Review Date Range =====")
      dated.select(
        min("event_time").alias("earliest_review"),
        max("event_time").alias("latest_review")
      ).show(false)

      // 11. Reviews per year
      println("\n===== Reviews Per Year =====")
      dated.groupBy(year(col("event_time")).alias("year"))
        .count()
        .orderBy("year")
        .show(30, false)

      // 12. Most reviewed parent products
      println("\n===== Top 10 Reviewed Products =====")
      df.groupBy("parent_asin")
        .count()
        .orderBy(desc("count"), asc("parent_asin"))
        .show(10, false)

    } finally {
      spark.stop()
    }
  }
}
