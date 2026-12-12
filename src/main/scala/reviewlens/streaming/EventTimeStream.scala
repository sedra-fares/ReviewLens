
package reviewlens.streaming

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{
  Trigger,
  StreamingQueryListener
}

import org.mongodb.scala._
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{
  Indexes,
  IndexOptions,
  ReplaceOneModel,
  ReplaceOptions
}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/**
 * Performs stateful event-time analytics on Amazon reviews
 * consumed from Kafka.
 *
 * Reviews are grouped by product and fixed-duration event-time
 * windows to calculate review counts and rating distributions.
 *
 * Supports watermarking, checkpoint recovery, console output,
 * MongoDB persistence, and streaming performance monitoring.
 */
object EventTimeStream {

  /**
   * Aggregates reviews into non-overlapping event-time windows.
   *
   * The watermark allows Spark to manage aggregation state
   * and discard events belonging to expired windows.
   */
  def aggregateReviews(
                        reviews: DataFrame,
                        windowDuration: String,
                        watermarkDelay: String
                      ): DataFrame = {

    reviews

      // Track progress using the original review timestamp.
      .withWatermark("review_datetime", watermarkDelay)

      // Maintain independent state for each product and window.
      .groupBy(
        window(col("review_datetime"), windowDuration),
        col("parent_asin")
      )

      // Calculate review volume and rating distribution.
      .agg(
        count("*").as("review_count"),

        count(when(col("rating") === 1, 1))
          .as("rating_1_count"),

        count(when(col("rating") === 2, 1))
          .as("rating_2_count"),

        count(when(col("rating") === 3, 1))
          .as("rating_3_count"),

        count(when(col("rating") === 4, 1))
          .as("rating_4_count"),

        count(when(col("rating") === 5, 1))
          .as("rating_5_count")
      )

      // Flatten the window structure for downstream storage.
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("parent_asin"),
        col("review_count"),
        col("rating_1_count"),
        col("rating_2_count"),
        col("rating_3_count"),
        col("rating_4_count"),
        col("rating_5_count")
      )
  }

  /**
   * Persists updated window statistics to MongoDB.
   *
   * Deterministic window identifiers and upserts prevent
   * duplicate window documents during micro-batch retries.
   */
  private def writeMongoBatch(
                               batch: DataFrame,
                               batchId: Long,
                               uri: String,
                               collectionName: String,
                               windowDuration: String
                             ): Unit = {

    val client = MongoClient(uri)

    try {

      val collection = client
        .getDatabase("reviewlens")
        .getCollection[Document](collectionName)

      // Ensure each product-window combination is unique.
      Await.result(
        collection.createIndex(
          Indexes.ascending("window_id"),
          IndexOptions().unique(true)
        ).toFuture(),
        30.seconds
      )

      val records = batch

        // Store the aggregation duration with each result.
        .withColumn(
          "window_duration",
          lit(windowDuration)
        )

        // Generate a stable identifier for each product window.
        .withColumn(
          "window_id",
          sha2(
            to_json(
              struct(
                col("parent_asin"),
                col("window_start"),
                col("window_end"),
                col("window_duration")
              )
            ),
            256
          )
        )

        // Record when the analytical result was updated.
        .withColumn(
          "updated_at",
          current_timestamp()
        )

      // Process bounded groups to avoid collecting the
      // entire micro-batch into driver memory.
      records.toJSON
        .toLocalIterator()
        .asScala
        .grouped(500)
        .foreach { group =>

          // Replace existing window statistics or insert
          // a new document if the window does not exist.
          val operations = group.map { json =>

            val document = Document(json)

            val filter = Document(
              "window_id" ->
                document.getString("window_id")
            )

            ReplaceOneModel[Document](
              filter,
              document,
              ReplaceOptions().upsert(true)
            )
          }.toSeq

          // Execute multiple upserts in one bulk operation.
          val result = Await.result(
            collection.bulkWrite(operations).toFuture(),
            30.seconds
          )

          println(
            s"Window batch $batchId: " +
              s"matched=${result.getMatchedCount}, " +
              s"modified=${result.getModifiedCount}, " +
              s"upserted=${result.getUpserts.size()}"
          )
        }

      println(s"Window batch $batchId persisted")

    } finally {

      // Release the MongoDB connection even if a write fails.
      client.close()
    }
  }

  def main(args: Array[String]): Unit = {

    // 1. Application configuration
    // Read the Kafka topic and output sink from arguments.
    val topic = args.headOption.getOrElse("reviews")
    val sink = args.lift(1).getOrElse("console")

    require(
      Set("console", "mongodb").contains(sink),
      "Sink must be console or mongodb"
    )

    // Keep window statistics separate from raw reviews
    // and NLP feedback collections.
    val collectionName = sys.env.getOrElse(
      "EVENT_TIME_COLLECTION",
      "review_windows"
    )

    val broker = sys.env.getOrElse(
      "REVIEWLENS_KAFKA_BOOTSTRAP",
      sys.env.getOrElse(
        "KAFKA_BOOTSTRAP_SERVERS",
        "127.0.0.1:9092"
      )
    )

    // The 90-day duration was selected using the measured
    // product-level review density of the prepared dataset.
    val windowDuration = sys.env.getOrElse(
      "EVENT_TIME_WINDOW",
      "90 days"
    )

    // Initial lateness tolerance, evaluated through
    // controlled out-of-order event tests.
    val watermarkDelay = sys.env.getOrElse(
      "EVENT_TIME_WATERMARK",
      "7 days"
    )

    // Use independent checkpoints for each topic and sink.
    val checkpointLocation = sys.env.getOrElse(
      "EVENT_TIME_CHECKPOINT",
      s"data/checkpoints/${topic}_event_time_$sink"
    )

    // Starting offsets apply when creating a new checkpoint.
    // Existing checkpoints restore previously processed offsets.
    val startingOffsets = sys.env.getOrElse(
      "EVENT_TIME_STARTING_OFFSETS",
      "earliest"
    )

    require(
      Set("earliest", "latest").contains(startingOffsets),
      "Starting offsets must be earliest or latest"
    )

    // 2. Spark session initialization

    val spark = SparkSession.builder()
      .appName("ReviewLens Event-Time Streaming")
      .master(
        sys.env.getOrElse(
          "REVIEWLENS_SPARK_MASTER",
          "local[*]"
        )
      )

      // Ensure consistent interpretation of event timestamps.
      .config("spark.sql.session.timeZone", "UTC")

      // Initial partition count for local streaming workloads.
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 3. Streaming performance monitoring

    // Register the listener before starting the query
    // to capture lifecycle events and micro-batch metrics.
    spark.streams.addListener(
      new StreamingQueryListener {

        override def onQueryStarted(
                                     event: StreamingQueryListener.QueryStartedEvent
                                   ): Unit = {
          println(s"Streaming query started: ${event.id}")
        }

        // Report throughput, processing duration, Kafka
        // offsets, watermark progression and state metrics.
        override def onQueryProgress(
                                      event: StreamingQueryListener.QueryProgressEvent
                                    ): Unit = {
          println(s"STREAM_METRICS ${event.progress.json}")
        }

        // No additional action is required for idle queries.
        override def onQueryIdle(
                                  event: StreamingQueryListener.QueryIdleEvent
                                ): Unit = ()

        override def onQueryTerminated(
                                        event: StreamingQueryListener.QueryTerminatedEvent
                                      ): Unit = {
          println(s"Streaming query terminated: ${event.id}")
        }
      }
    )

    try {

      // Display the active configuration for reproducibility.
      println("\n=== Event-Time Streaming Configuration ===")
      println(s"Kafka broker: $broker")
      println(s"Kafka topic: $topic")
      println(s"Output sink: $sink")
      println(s"Starting offsets: $startingOffsets")
      println(s"Window duration: $windowDuration")
      println(s"Watermark delay: $watermarkDelay")
      println(s"Checkpoint: $checkpointLocation")

      if (sink == "mongodb") {
        println(s"MongoDB collection: $collectionName")
      }

      // 4. Kafka streaming source

      // Continuously consume review messages from Kafka.
      val kafkaStream = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topic)
        .option("startingOffsets", startingOffsets)
        .load()

      // 5. Review parsing and validation

      // Deserialize Kafka JSON messages using the existing
      // project schema to maintain pipeline compatibility.
      val parsedReviews = kafkaStream
        .select(
          from_json(
            col("value").cast("string"),
            ReviewSchema.schema
          ).as("review")
        )
        .select("review.*")

      // Reuse the existing review validation rules.
      val validReviews =
        ReviewValidator.validate(parsedReviews)

      // 6. Stateful event-time aggregation

      // Apply watermarking and maintain product-level
      // window statistics across multiple micro-batches.
      val windowedReviews = aggregateReviews(
        validReviews,
        windowDuration,
        watermarkDelay
      )

      // 7. Streaming output configuration

      val writer = windowedReviews.writeStream
        .queryName("reviewlens_event_time")

        // Emit only aggregation rows updated in each batch.
        .outputMode("update")

        // Persist offsets and state for fault recovery.
        .option(
          "checkpointLocation",
          checkpointLocation
        )

        // Schedule micro-batches at five-second intervals.
        .trigger(Trigger.ProcessingTime("5 seconds"))

      // 8. Start the selected output sink
      val query = sink match {

        // Console output for development and correctness tests.
        case "console" =>
          writer
            .format("console")
            .option("truncate", "false")
            .option("numRows", "50")
            .start()

          // Persistent analytical results for downstream usage.
        case "mongodb" =>

          val uri = sys.env.getOrElse(
            "MONGODB_URI",
            throw new IllegalArgumentException(
              "MONGODB_URI must be configured"
            )
          )

          // Persist updated window results after each
          // successful stateful aggregation micro-batch.
          writer
            .foreachBatch {
              (batch: DataFrame, batchId: Long) =>
                writeMongoBatch(
                  batch,
                  batchId,
                  uri,
                  collectionName,
                  windowDuration
                )
            }
            .start()
      }

      // 9. Query lifecycle and resource cleanup
      try {

        // Keep the streaming application running until stopped.
        query.awaitTermination()

      } finally {
        query.stop()
      }

    } finally {

      // Release Spark resources on termination or failure.
      spark.stop()
    }
  }
}
