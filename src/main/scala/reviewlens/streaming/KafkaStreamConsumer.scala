
package reviewlens.streaming

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import org.mongodb.scala._
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{ReplaceOneModel, ReplaceOptions}

import scala.concurrent.Await
import scala.concurrent.duration._

object KafkaStreamConsumer {

  def main(args: Array[String]): Unit = {

    // 1. Configure Kafka and streaming execution settings

    val topic = args.headOption.getOrElse("reviews")

    val sinkMode = args.lift(1).getOrElse("mongodb")

    val startingOffsets = args.lift(2).getOrElse("latest")

    val kafkaBootstrapServers = sys.env.getOrElse(
      "KAFKA_BOOTSTRAP_SERVERS",
      "localhost:9092"
    )

    val productsPath = sys.env.getOrElse(
      "PRODUCTS_DATA_PATH",
      "data/processed/products.jsonl"
    )

    require(
      Set("console", "mongodb").contains(sinkMode),
      "Sink mode must be console or mongodb"
    )

    require(
      Set("earliest", "latest").contains(startingOffsets),
      "Starting offsets must be earliest or latest"
    )

    // Use a separate checkpoint for console testing
    // to avoid interfering with the MongoDB stream.

    val checkpointLocation =
      if (sinkMode == "console") {
        s"data/checkpoints/${topic}_console"
      } else {
        sys.env.getOrElse(
          "SPARK_CHECKPOINT_LOCATION",
          "data/checkpoints/reviews"
        )
      }

    // 2. Create Spark session

    val spark = SparkSession.builder()
      .appName("ReviewLens Kafka Streaming")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("\n===== ReviewLens Streaming Configuration =====")
      println(s"Kafka server: $kafkaBootstrapServers")
      println(s"Kafka topic: $topic")
      println(s"Sink mode: $sinkMode")
      println(s"Starting offsets: $startingOffsets")
      println(s"Product catalog: $productsPath")
      println(s"Checkpoint: $checkpointLocation")

      // 3. Define the required product metadata schema
      //
      // Only the fields needed for streaming enrichment
      // are loaded from the complete product catalog.

      val productSchema = StructType(Seq(
        StructField("parent_asin", StringType, false),
        StructField("brand", StringType, false),
        StructField("product_type", StringType, false)
      ))

      // 4. Load the static product metadata DataFrame

      val productsDF = spark.read
        .schema(productSchema)
        .option("mode", "FAILFAST")
        .json(productsPath)
        .select(
          col("parent_asin"),
          col("brand"),
          col("product_type")
        )
        .cache()

      try {

        // 5. Validate product metadata before starting
        // the streaming query.

        val productCount = productsDF.count()

        require(
          productCount > 0,
          "Product catalog is empty"
        )

        val uniqueProductCount = productsDF
          .select("parent_asin")
          .distinct()
          .count()

        require(
          uniqueProductCount == productCount,
          "Duplicate parent_asin values in product catalog"
        )

        val invalidProducts = productsDF.filter(
          col("parent_asin").isNull ||
            col("brand").isNull ||
            col("product_type").isNull ||
            length(trim(col("parent_asin"))) === 0 ||
            length(trim(col("brand"))) === 0 ||
            length(trim(col("product_type"))) === 0
        ).count()

        require(
          invalidProducts == 0,
          "Invalid product metadata detected"
        )

        println("\n===== Static Product Metadata =====")
        println(s"Loaded products: $productCount")
        println(s"Unique products: $uniqueProductCount")
        println(s"Invalid products: $invalidProducts")

        productsDF.show(5, false)

        // 6. Read streaming messages from Kafka

        val kafkaDF = spark.readStream
          .format("kafka")
          .option(
            "kafka.bootstrap.servers",
            kafkaBootstrapServers
          )
          .option("subscribe", topic)
          .option("startingOffsets", startingOffsets)
          .load()

        // 7. Convert Kafka binary values to JSON strings

        val rawReviewsDF = kafkaDF.select(
          col("value").cast("string").as("review_json")
        )

        // 8. Parse incoming JSON using the existing
        // 11-field review schema.

        val reviewsDF = rawReviewsDF
          .select(
            from_json(
              col("review_json"),
              ReviewSchema.schema
            ).as("review")
          )
          .select("review.*")

        // 9. Validate incoming reviews using the
        // existing review validation rules.

        val validReviewsDF =
          ReviewValidator.validate(reviewsDF)

        // 10. Enrich streaming reviews with static
        // product metadata using parent_asin.
        //
        // A broadcast join is appropriate because
        // the product catalog contains only 50 products.
        //
        // A left join preserves unmatched reviews
        // so they can be detected during validation.

        val enrichedReviewsDF = validReviewsDF.join(
          broadcast(productsDF),
          Seq("parent_asin"),
          "left"
        )

        println("\n===== Enriched Review Schema =====")

        enrichedReviewsDF.printSchema()

        // 11. Start the streaming query.
        //
        // Console mode: display enriched reviews.
        // MongoDB mode: store enriched reviews using upserts.

        val query = enrichedReviewsDF.writeStream
          .outputMode("append")
          .foreachBatch(
            (batchDF: DataFrame, batchId: Long) => {

              // Cache the batch because multiple actions
              // are performed on the same records.

              val cachedBatch = batchDF.cache()

              try {

                // 12. Validate metadata enrichment

                val totalReviews = cachedBatch.count()

                val unmatchedReviews = cachedBatch.filter(
                  col("brand").isNull ||
                    col("product_type").isNull
                ).count()

                val matchedReviews =
                  totalReviews - unmatchedReviews

                println(s"\n===== Enrichment Batch $batchId =====")
                println(s"Total reviews: $totalReviews")
                println(s"Enriched reviews: $matchedReviews")
                println(s"Unmatched reviews: $unmatchedReviews")

                // Stop processing if any review does not
                // have matching product metadata.

                require(
                  unmatchedReviews == 0,
                  "Reviews without matching product metadata detected"
                )

                // 13. Console testing mode
                //
                // Display enriched reviews without
                // writing anything to MongoDB.

                if (sinkMode == "console") {

                  cachedBatch.select(
                    "review_id",
                    "parent_asin",
                    "brand",
                    "product_type",
                    "rating",
                    "review_datetime"
                  ).show(30, false)

                } else if (totalReviews > 0) {

                  // 14. MongoDB storage mode
                  //
                  // Preserve the existing MongoDB
                  // integration and upsert logic.

                  cachedBatch.show(3, false)

                  cachedBatch.toJSON.foreachPartition(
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

                        val collection = database.getCollection(
                          sys.env.getOrElse(
                            "MONGODB_COLLECTION",
                            "reviews"
                          )
                        )

                        // Write reviews in groups of 500
                        // to reduce database requests.

                        jsonIterator.grouped(500).foreach(
                          (jsonBatch: Seq[String]) => {

                            val documents: List[Document] =
                              jsonBatch.map(
                                (json: String) => Document(json)
                              ).toList

                            if (documents.nonEmpty) {

                              // Use review_id as the upsert
                              // key to avoid duplicate reviews
                              // during streaming retries.

                              val operations = documents.map {
                                document =>

                                  new ReplaceOneModel[Document](
                                    Document(
                                      "review_id" ->
                                        document.get("review_id")
                                    ),
                                    document,
                                    ReplaceOptions().upsert(true)
                                  )
                              }

                              val bulkResult = Await.result(
                                collection
                                  .bulkWrite(operations)
                                  .toFuture(),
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

              } finally {

                // Release the cached micro-batch.

                cachedBatch.unpersist()
              }
            }
          )
          .option(
            "checkpointLocation",
            checkpointLocation
          )
          .start()

        println("\nKafka stream started!")

        // 15. Keep the streaming application running

        query.awaitTermination()

      } finally {

        // Release the static product catalog.

        productsDF.unpersist()
      }

    } finally {

      // Stop Spark when the application terminates.

      spark.stop()
    }
  }
}
