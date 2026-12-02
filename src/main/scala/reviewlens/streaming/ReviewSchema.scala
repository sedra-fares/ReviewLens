
package reviewlens.streaming

import org.apache.spark.sql.types._

object ReviewSchema {

  val schema: StructType = StructType(Seq(
    StructField("review_id", StringType, false),
    StructField("asin", StringType, false),
    StructField("parent_asin", StringType, false),
    StructField("user_id", StringType, false),
    StructField("rating", IntegerType, false),
    StructField("title", StringType, false),
    StructField("text", StringType, false),
    StructField("timestamp", LongType, false),
    StructField("review_datetime", TimestampType, false),
    StructField("helpful_vote", LongType, true),
    StructField("verified_purchase", BooleanType, false)
  ))
}
