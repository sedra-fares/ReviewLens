package reviewlens.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object KafkaStreamConsumer {

  def main(args: Array[String]): Unit = {

    val topic = args.headOption.getOrElse("reviews")

    // 1. Create Spark session
    val spark = SparkSession.builder()
      .appName("ReviewLens Kafka Streaming")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 2. Read incoming messages from Kafka
    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .load()

    // 3. Convert Kafka binary values into strings
    val rawReviewsDF = kafkaDF.select(
      col("value").cast("string").as("review_json")
    )

    // 4. Parse JSON using the agreed review schema
    val reviewsDF = rawReviewsDF
      .select(
        from_json(
          col("review_json"),
          ReviewSchema.schema
        ).as("review")
      )
      .select("review.*")

    // 5. Validate parsed reviews
    val validReviewsDF = ReviewValidator.validate(reviewsDF)

    // 6. Display the schema
    validReviewsDF.printSchema()

    // 7. Display valid reviews in the console
    val query = validReviewsDF.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "true")
      .start()

    // 8. Keep the streaming application running
    query.awaitTermination()
  }
}