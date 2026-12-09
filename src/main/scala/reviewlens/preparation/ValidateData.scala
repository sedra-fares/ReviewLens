
package reviewlens.preparation

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

object ValidateData {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens - Data Validation")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    val inputPath =
      "data/processed/reviews_selected.jsonl"

    try {
      println("Validating Scala cleaned dataset...\n")

      // Read each JSONL record with Spark.
      // Assign line numbers for error reporting and ordering checks.
      val results = spark.read
        .textFile(inputPath)
        .rdd
        .zipWithIndex()
        .mapPartitions { partition =>

          val mapper = new ObjectMapper()

          val expectedFields = Set(
            "review_id", "asin", "parent_asin",
            "user_id", "rating", "title", "text",
            "timestamp", "review_datetime",
            "helpful_vote", "verified_purchase"
          )

          val formatter = DateTimeFormatter
            .ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'")
            .withZone(ZoneOffset.UTC)

          // Match Python's Unicode-aware whitespace normalization.
          def normalize(text: String): String =
            text.replaceAll("(?U)\\s+", " ").trim

          partition.map { case (line, index) =>

            val issues = ArrayBuffer[String]()

            var reviewId = ""
            var timestamp = -1L

            try {
              val review = mapper.readTree(line)

              if (review == null || !review.isObject) {
                issues += "Record is not a JSON object"

              } else {

                // 1. Exact schema
                val fields = review.fieldNames().asScala.toSet

                if (fields != expectedFields) {
                  issues += "Incorrect schema"
                }

                // 2. Review ID
                val idNode = review.get("review_id")

                if (
                  idNode == null ||
                    !idNode.isTextual ||
                    !idNode.asText().matches("[0-9a-f]{64}")
                ) {
                  issues += "Invalid review ID"
                } else {
                  reviewId = idNode.asText()
                }

                // 3. Essential strings
                Seq("asin", "parent_asin", "user_id", "text")
                  .foreach { field =>

                    val node = review.get(field)

                    if (
                      node == null ||
                        !node.isTextual ||
                        normalize(node.asText()).isEmpty
                    ) {
                      issues += s"Invalid $field"
                    }
                  }

                // 4. Rating
                val rating = review.get("rating")

                if (
                  rating == null ||
                    !rating.isIntegralNumber ||
                    !rating.canConvertToLong ||
                    rating.longValue() < 1 ||
                    rating.longValue() > 5
                ) {
                  issues += "Invalid rating"
                }

                // 5. Timestamp and UTC datetime
                val timeNode = review.get("timestamp")
                val datetimeNode = review.get("review_datetime")

                if (
                  timeNode == null ||
                    !timeNode.isIntegralNumber ||
                    !timeNode.canConvertToLong ||
                    timeNode.longValue() < 0
                ) {
                  issues += "Invalid timestamp"

                } else {
                  timestamp = timeNode.longValue()

                  try {
                    val expectedDatetime = formatter.format(
                      Instant.ofEpochMilli(timestamp)
                    )

                    if (
                      datetimeNode == null ||
                        !datetimeNode.isTextual ||
                        datetimeNode.asText() != expectedDatetime
                    ) {
                      issues += "Timestamp and datetime mismatch"
                    }

                  } catch {
                    case _: java.time.DateTimeException =>
                      issues += "Invalid datetime"
                  }
                }

                // 6. Helpful votes
                val votes = review.get("helpful_vote")

                if (
                  votes == null ||
                    (!votes.isNull && (
                      !votes.isIntegralNumber ||
                        !votes.canConvertToLong ||
                        votes.longValue() < 0
                      ))
                ) {
                  issues += "Invalid helpful votes"
                }

                // 7. Verified purchase
                val verified = review.get("verified_purchase")

                if (verified == null || !verified.isBoolean) {
                  issues += "Invalid verified purchase"
                }

                // 8. Text normalization
                Seq("title", "text").foreach { field =>
                  val node = review.get(field)

                  if (node == null || !node.isTextual) {
                    issues += s"Invalid $field"

                  } else if (node.asText() != normalize(node.asText())) {
                    issues += s"Unnormalized $field"
                  }
                }
              }

            } catch {
              case _: com.fasterxml.jackson.core.JsonProcessingException =>
                issues += "Invalid JSON"
            }

            // Line number, ID, timestamp, validation issues
            (index + 1L, reviewId, timestamp, issues.toList)
          }
        }
        .cache()

      // 9. Count valid and invalid records
      val total = results.count()

      val invalid = results.filter {
        case (_, _, _, issues) => issues.nonEmpty
      }

      val invalidCount = invalid.count()

      // 10. Check duplicate review IDs
      val ids = results
        .map(_._2)
        .filter(_.nonEmpty)

      val idCount = ids.count()
      val uniqueIds = ids.distinct().count()

      val duplicateIds = idCount - uniqueIds

      // 11. Check chronological order.
      // CleanData writes one part file, so line order is defined.
      val current = results.map {
        case (lineNumber, _, timestamp, _) =>
          (lineNumber, timestamp)
      }

      val previous = results.map {
        case (lineNumber, _, timestamp, _) =>
          (lineNumber + 1L, timestamp)
      }

      val outOfOrder = current.join(previous)
        .filter {
          case (_, (now, before)) => now < before
        }
        .count()

      // 12. Report results
      println("===== Validation Summary =====")
      println(s"Total reviews: $total")
      println(s"Unique valid review IDs: $uniqueIds")
      println(s"Records passing field checks: ${total - invalidCount}")
      println(s"Invalid records: $invalidCount")
      println(s"Duplicate review IDs: $duplicateIds")
      println(s"Out-of-order transitions: $outOfOrder")

      if (
        total > 0 &&
          invalidCount == 0 &&
          duplicateIds == 0 &&
          outOfOrder == 0
      ) {
        println("\nSUCCESS: All validation checks passed.")

      } else {
        println("\nFAILED: Validation errors detected.")

        invalid.take(5).foreach {
          case (lineNumber, _, _, issues) =>
            println(s"Line $lineNumber: ${issues.mkString(", ")}")
        }

        throw new IllegalStateException(
          "Cleaned dataset validation failed"
        )
      }

      // 13. Validate candidate product coverage
      val reviews = spark.read.json(inputPath)

      val candidates = spark.read.json(
        "data/processed/products.jsonl"
      )

      val unmatchedReviews = reviews.join(
        candidates.select("parent_asin"),
        Seq("parent_asin"),
        "left_anti"
      ).count()

      require(
        unmatchedReviews == 0,
        "Reviews outside candidate products detected"
      )

      val reviewCounts = reviews
        .groupBy("parent_asin")
        .agg(count(lit(1)).as("review_count"))

      val productCoverage = candidates
        .select(
          "parent_asin",
          "brand",
          "product_type",
          "selected_review_count"
        )
        .join(reviewCounts, Seq("parent_asin"), "left")
        .na.fill(0L, Seq("review_count"))

      val brandCoverage = productCoverage
        .groupBy("brand")
        .agg(
          countDistinct("parent_asin").as("total_products"),

          sum("review_count").as("total_reviews"),

          count_if(
            col("review_count").between(300, 500)
          ).as("valid_products")
        )

      println("\n===== Brand Coverage =====")

      brandCoverage
        .orderBy("brand")
        .show(20, truncate = false)

      println(s"Unmatched reviews: $unmatchedReviews")

      // Validate the final product catalog size
      require(
        candidates.count() == 50,
        "Expected exactly 50 products"
      )

      // Validate unique product identifiers
      require(
        candidates.select("parent_asin").distinct().count() == 50,
        "Duplicate product identifiers detected"
      )

      // Validate the number of brands
      require(
        brandCoverage.count() == 10,
        "Expected exactly 10 brands"
      )

      // Validate product coverage per brand
      require(
        brandCoverage.filter(
          col("total_products") =!= 5 ||
            col("valid_products") =!= 5
        ).count() == 0,
        "Each brand must have exactly 5 valid products"
      )

      // Validate review counts per product
      require(
        productCoverage.filter(
          !col("review_count").between(300, 500)
        ).count() == 0,
        "Each product must have between 300 and 500 reviews"
      )

      // Validate catalog counts against actual reviews
      require(
        productCoverage.filter(
          col("selected_review_count").isNull ||
            col("selected_review_count") =!= col("review_count")
        ).count() == 0,
        "Catalog review counts do not match actual review counts"
      )

      println("\nSUCCESS: Final product coverage validation passed.")

      // 14. Explore historical timestamp distribution
      println("\n===== Historical Review Coverage =====")

      reviews.agg(
        min("review_datetime").as("earliest_review"),
        max("review_datetime").as("latest_review")
      ).show(truncate = false)

      reviews
        .withColumn(
          "year",
          year(timestamp_millis(col("timestamp")))
        )
        .groupBy("year")
        .agg(count(lit(1)).as("review_count"))
        .orderBy("year")
        .show(50, truncate = false)

      println("\nSUCCESS: Product coverage checks passed.")

      results.unpersist()

    } finally {
      spark.stop()
    }
  }
}
