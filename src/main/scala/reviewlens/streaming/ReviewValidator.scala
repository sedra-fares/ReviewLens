package reviewlens.streaming

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

object ReviewValidator {

  // Define validation rules
  val isValid: Column =
    col("review_id").isNotNull &&
      length(trim(col("review_id"))) > 0 &&
      col("asin").isNotNull &&
      col("parent_asin").isNotNull &&
      col("user_id").isNotNull &&
      col("rating").isNotNull &&
      col("rating").between(1, 5) &&
      col("title").isNotNull &&
      col("text").isNotNull &&
      length(trim(col("text"))) > 0 &&
      col("timestamp").isNotNull &&
      col("review_datetime").isNotNull &&
      col("verified_purchase").isNotNull

  // Keep only valid reviews
  def validate(reviewsDF: DataFrame): DataFrame = {
    reviewsDF.filter(isValid)
  }
}