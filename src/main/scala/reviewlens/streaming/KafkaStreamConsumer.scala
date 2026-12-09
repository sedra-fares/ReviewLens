package reviewlens.streaming

import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.util.UUID
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.mongodb.scala.MongoClient
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{ReplaceOneModel, ReplaceOptions}
import reviewlens.nlp.FeedbackPipeline
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Streams validated Kafka reviews to local NLP JSON or to the MongoDB reviews collection. */
object KafkaStreamConsumer {
  /** Preserves ReviewSchema and ReviewValidator, adding Kafka arrival time for
    * benchmarking and an offset limit to bound driver-side inference.
    */
  def reviews(spark: SparkSession, broker: String, topic: String, offset: String, maxRows: Int): DataFrame = {
    readReviews(spark, broker, topic, offset, Some(maxRows))
  }

  private def readReviews(spark: SparkSession, broker: String, topic: String, offset: String,
      maxRows: Option[Int]): DataFrame = {
    val source = spark.readStream.format("kafka").option("kafka.bootstrap.servers", broker)
      .option("subscribe", topic).option("startingOffsets", offset)
    maxRows.foreach(rows => source.option("maxOffsetsPerTrigger", rows))
    val kafka = source.load()
    val parsed = kafka.select(from_json(col("value").cast("string"),ReviewSchema.schema).as("review"),
      unix_millis(col("timestamp")).as("_arrival_ms")).select("review.*","_arrival_ms")
    ReviewValidator.validate(parsed)
  }

  /** Publishes a batch once by moving a completed staging directory into place.
    * This requires one writer per output root and an atomic move on that filesystem.
    * The batch directory is a replay marker separate from Spark's offset checkpoint.
    */
  private[reviewlens] def writeLocalBatch(spark: SparkSession, directory: Path, id: Long,
      rows: Vector[FeedbackPipeline.Enriched]): Unit = {
    import spark.implicits._
    val finalPath = directory.resolve(f"batch-$id%020d")
    if (!Files.exists(finalPath)) {
      val temporary = directory.resolve(s".pending-${UUID.randomUUID()}")
      try {
        spark.createDataset(rows).coalesce(1).write.option("ignoreNullFields", "false").json(temporary.toString)
        Files.move(temporary,finalPath,StandardCopyOption.ATOMIC_MOVE)
      } finally if (Files.exists(temporary)) {
        Using.resource(Files.walk(temporary))(_.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists))
      }
    }
  }

  def main(args: Array[String]): Unit = {
    val topic = args.headOption.getOrElse("reviews")
    val broker = sys.env.getOrElse("REVIEWLENS_KAFKA_BOOTSTRAP", "127.0.0.1:9092")
    val offset = sys.env.getOrElse("REVIEWLENS_KAFKA_START", "latest")
    val sink = sys.env.getOrElse("REVIEWLENS_STREAM_SINK", "local-json")
    require(Set("local-json", "mongodb")(sink), "REVIEWLENS_STREAM_SINK must be local-json or mongodb")
    val defaultMaster = if (sink == "mongodb") "local[*]" else "local[2]"
    val spark = SparkSession.builder.appName("ReviewLens Kafka")
      .master(sys.env.getOrElse("REVIEWLENS_SPARK_MASTER", defaultMaster))
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    try {
      if (sink == "mongodb") streamToMongo(spark, broker, topic, offset)
      else streamToLocalJson(spark, broker, topic, offset)
    } finally spark.stop()
  }

  private def streamToLocalJson(spark: SparkSession, broker: String, topic: String, offset: String): Unit = {
    val root = Paths.get(sys.env.getOrElse("REVIEWLENS_NLP_OUTPUT", s"artifacts/live_nlp/$topic"))
    val target = Files.createDirectories(root.resolve("batches"))
    val settings = FeedbackPipeline.fromEnvironment()

    // Create the models outside foreachBatch so each trigger reuses the same instances.
    Using.resource(FeedbackPipeline.open(spark, settings)) { pipeline =>
      val query = reviews(spark, broker, topic, offset, settings.maxBatchRows)
        .writeStream.option("checkpointLocation", root.resolve("checkpoint").toString)
        .trigger(Trigger.ProcessingTime(sys.env.getOrElse("REVIEWLENS_NLP_TRIGGER", "1 second")))
        // On restart, skip inference and writing for any batch whose directory was committed.
        .foreachBatch { (batch: DataFrame, id: Long) =>
          val committed = target.resolve(f"batch-$id%020d")
          if (!Files.exists(committed)) {
            val rows = pipeline.enrich(batch)
            // Commit even an empty accepted batch as a replay marker.
            writeLocalBatch(spark, target, id, rows)
          }
        }.start()
      try query.awaitTermination() finally if (query.isActive) query.stop()
    }
  }

  private def streamToMongo(spark: SparkSession, broker: String, topic: String, offset: String): Unit = {
    val mongoUri = sys.env.getOrElse("MONGODB_URI", throw new IllegalArgumentException("MONGODB_URI is not configured"))
    val checkpoint = sys.env.getOrElse("SPARK_CHECKPOINT_LOCATION", "data/checkpoints/reviews")

    // Preserve the flat review schema and main's review_id upserts on the MongoDB path.
    val query = readReviews(spark, broker, topic, offset, None).drop("_arrival_ms").writeStream
      .outputMode("append")
      .option("checkpointLocation", checkpoint)
      .foreachBatch { (batch: DataFrame, _: Long) =>
        batch.toJSON.foreachPartition { (json: Iterator[String]) =>
          if (json.hasNext) {
            Using.resource(MongoClient(mongoUri)) { client =>
              val reviews = client.getDatabase("reviewlens").getCollection("reviews")
              json.grouped(500).foreach { group =>
                val writes = group.map { item =>
                  val document = Document(item)
                  new ReplaceOneModel[Document](
                    Document("review_id" -> document.get("review_id")), document, ReplaceOptions().upsert(true))
                }
                Await.result(reviews.bulkWrite(writes).toFuture(), 30.seconds)
                ()
              }
            }
          }
        }
      }.start()
    try query.awaitTermination() finally if (query.isActive) query.stop()
  }
}
