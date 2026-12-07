package reviewlens.streaming

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

import org.mongodb.scala._
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{ReplaceOneModel, ReplaceOptions}

import scala.concurrent.Await
import scala.concurrent.duration._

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

    // 2. Read from Kafka
    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .load()

    // 3. Convert Kafka value to JSON string
    val rawReviewsDF = kafkaDF.select(
      col("value").cast("string").as("review_json")
    )

    // 4. Parse JSON
    val reviewsDF = rawReviewsDF
      .select(
        from_json(
          col("review_json"),
          ReviewSchema.schema
        ).as("review")
      )
      .select("review.*")

    // 5. Validate reviews
    val validReviewsDF = ReviewValidator.validate(reviewsDF)

    // 6. Write valid reviews to MongoDB Atlas
    val query = validReviewsDF.writeStream
      .outputMode("append")
      .foreachBatch(
        (batchDF: DataFrame, batchId: Long) => {
          println("Starting Kafka stream...")
          println(s"Processing batch: $batchId")
          println(s"Batch records count: ${batchDF.count()}")
          batchDF.show(3, false)

          batchDF.toJSON.foreachPartition(
            (jsonIterator: Iterator[String]) => {

              val mongoUri = sys.env.getOrElse(
                "MONGODB_URI",
                throw new RuntimeException(
                  "MONGODB_URI is not configured"
                )
              )

              val mongoClient = MongoClient(mongoUri)

              try {

                val database =
                  mongoClient.getDatabase("reviewlens")

                val collection =
                  database.getCollection("reviews")

                jsonIterator.grouped(500).foreach(
                  (jsonBatch: Seq[String]) => {

                    val documents: List[Document] =
                      jsonBatch.map(
                        (json: String) => Document(json)
                      ).toList

                    if (documents.nonEmpty) {

                      val operations = documents.map { document =>
                        new ReplaceOneModel[Document](
                          Document("review_id" -> document.get("review_id")),
                          document,
                          ReplaceOptions().upsert(true)
                        )
                      }

                      val bulkResult = Await.result(
                        collection.bulkWrite(operations).toFuture(),
                        30.seconds
                      )

                      println(
                        s"Processed ${documents.size} reviews using upsert. " +
                          s"Matched: ${bulkResult.getMatchedCount}, " +
                          s"Modified: ${bulkResult.getModifiedCount}, " +
                          s"Upserted: ${bulkResult.getUpserts.size}"
                      )
                    }
                  }
                )

              } finally {
                mongoClient.close()
              }
            }
          )
        }
      )
      .option(
        "checkpointLocation",
        sys.env.getOrElse(
          "SPARK_CHECKPOINT_LOCATION",
          "data/checkpoints/reviews"
        )
      )
      .start()
    println("Kafka stream started!")
    // 7. Keep streaming application running
    query.awaitTermination()
  }
}