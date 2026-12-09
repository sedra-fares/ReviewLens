
package reviewlens.preparation

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object CleanData {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens - Data Cleaning")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    val rawPath = "data/raw/electronics_targeted.jsonl"

    // Separate output while comparing Scala with Python
    val outputPath = "data/processed/scala_targeted_cleaned_output"

    try {

      // 1. Read raw dataset
      val raw = spark.read
        .option("mode", "FAILFAST")
        .json(rawPath)

      val initialCount = raw.count()
      println(s"Original reviews: $initialCount")

      // 2. Select required source fields
      val selected = raw.select(
        "asin",
        "parent_asin",
        "user_id",
        "rating",
        "title",
        "text",
        "timestamp",
        "helpful_vote",
        "verified_purchase"
      )

      // 3. Remove missing and blank essential fields
      val essential = selected.filter(
        col("asin").isNotNull &&
          col("parent_asin").isNotNull &&
          col("user_id").isNotNull &&
          col("text").isNotNull &&
          col("rating").isNotNull &&
          col("timestamp").isNotNull &&
          length(trim(col("asin"))) > 0 &&
          length(trim(col("parent_asin"))) > 0 &&
          length(trim(col("user_id"))) > 0 &&
          length(trim(col("text"))) > 0
      )

      // 4. Validate ratings
      val validRatings = essential
        .filter(col("rating").isin(1, 2, 3, 4, 5))
        .withColumn("rating", col("rating").cast("int"))

      // 5. Validate timestamps in milliseconds
      val validTimestamps = validRatings
        .filter(
          col("timestamp") >= 0 &&
            col("timestamp").cast("double") % 1 === 0 &&
            timestamp_millis(col("timestamp").cast("long")).isNotNull
        )
        .withColumn("timestamp", col("timestamp").cast("long"))

      // 6. Validate helpful votes and verified purchase
      val validFields = validTimestamps
        .filter(
          col("helpful_vote").isNull ||
            (
              col("helpful_vote") >= 0 &&
                col("helpful_vote").cast("double") % 1 === 0
              )
        )
        .filter(col("verified_purchase").isNotNull)
        .withColumn("helpful_vote", col("helpful_vote").cast("long"))

      // 7. Remove duplicates using original values
      val uniqueReviews = validFields.dropDuplicates(
        Seq("user_id", "asin", "timestamp", "text")
      )

      // 8. Reproduce the Python review ID input
      // Python json.dumps uses comma + space by default.
      val identityJson = udf(
        (userId: String, asin: String, timestamp: Long, text: String) => {
          val mapper = new ObjectMapper()

          s"[${mapper.writeValueAsString(userId)}, " +
            s"${mapper.writeValueAsString(asin)}, " +
            s"$timestamp, ${mapper.writeValueAsString(text)}]"
        }
      )

      val withIds = uniqueReviews.withColumn(
        "review_id",
        sha2(
          identityJson(
            col("user_id"),
            col("asin"),
            col("timestamp"),
            col("text")
          ),
          256
        )
      )

      // 9. Normalize review content AFTER ID generation
      // 9. Normalize Unicode whitespace AFTER ID generation
      val normalized = withIds
        .withColumn(
          "text",
          trim(regexp_replace(col("text"), "(?U)\\s+", " "))
        )
        .withColumn(
          "title",
          trim(
            regexp_replace(
              coalesce(col("title"), lit("")),
              "(?U)\\s+",
              " "
            )
          )
        )

      // 10. Add ISO 8601 UTC datetime
      val withDatetime = normalized.withColumn(
        "review_datetime",
        date_format(
          timestamp_millis(col("timestamp")),
          "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        )
      )

      // 11. Arrange the agreed schema
      val cleaned = withDatetime.select(
        "review_id",
        "asin",
        "parent_asin",
        "user_id",
        "rating",
        "title",
        "text",
        "timestamp",
        "review_datetime",
        "helpful_vote",
        "verified_purchase"
      )

      // 12. Sort chronologically for replay
      val sorted = cleaned.orderBy(
        col("timestamp").asc,
        col("review_id").asc
      )

      // 13. Serialize each review as a complete JSON object
      val jsonLines = sorted.select(
        to_json(
          struct(cleaned.columns.map(col): _*),
          Map("ignoreNullFields" -> "false")
        ).alias("value")
      )

      // Spark writes a directory containing part files.
      // We will consolidate the output after validation.
      // Write Spark output to a temporary directory.
      jsonLines.coalesce(1)
        .write
        .mode("overwrite")
        .text(outputPath)

      // Export the single Spark part file to the path used by Kafka.
      import java.nio.file.{Files, Paths, StandardCopyOption}

      val outputDir = Paths.get(outputPath)
      val stream = Files.list(outputDir)

      try {
        val partFile = stream
          .filter(path => path.getFileName.toString.startsWith("part-"))
          .findFirst()
          .orElseThrow(() =>
            new IllegalStateException("Spark output part file not found")
          )

        val finalPath =
          Paths.get("data/processed/electronics_targeted_cleaned.jsonl")

        Files.copy(
          partFile,
          finalPath,
          StandardCopyOption.REPLACE_EXISTING
        )

        println(s"Kafka-ready JSONL saved to: $finalPath")

      } finally {
        stream.close()
      }

      val finalCount = cleaned.count()

      println("\n===== Cleaning Summary =====")
      println(s"Original reviews: $initialCount")
      println(s"Removed reviews: ${initialCount - finalCount}")
      println(s"Cleaned reviews: $finalCount")
      println(s"Final columns: ${cleaned.columns.length}")
      println(s"Scala output saved to: $outputPath")

    } finally {
      spark.stop()
    }
  }
}
