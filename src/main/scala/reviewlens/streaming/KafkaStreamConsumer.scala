package reviewlens.streaming

import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.util.UUID
import com.fasterxml.jackson.databind.ObjectMapper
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

  private val json = new ObjectMapper()

  /** Bind replay markers to Spark's stable query ID and the configured Kafka source. */
  private[reviewlens] def checkLocalBinding(checkpoint: Path, output: Path, broker: String, topic: String,
      initialize: Boolean = false): Unit = {
    val marker = output.resolve(".reviewlens-checkpoint.json")
    val metadata = checkpoint.resolve("metadata")
    val commits = checkpoint.resolve("commits")
    lazy val lastCommit = if (!Files.isDirectory(commits)) None else Using.resource(Files.list(commits)) { paths =>
      paths.iterator().asScala.flatMap(_.getFileName.toString.toLongOption).maxOption
    }

    def binding: String = {
      require(Files.isRegularFile(metadata), "Local NLP batch markers require their original Spark checkpoint")
      val id = json.readTree(Files.readString(metadata)).path("id").textValue()
      require(id != null && id.nonEmpty, "Spark checkpoint metadata has no query ID")
      json.createObjectNode().put("query_id", id).put("checkpoint", checkpoint.toRealPath().toString)
        .put("output", output.toRealPath().toString).put("broker", broker).put("topic", topic).toString
    }

    if (Files.exists(marker)) {
      require(Files.readString(marker) == binding, "Local NLP output and checkpoint/source do not match")
      if (!initialize) lastCommit.foreach(id => require(Files.isDirectory(output.resolve(f"batch-$id%020d")),
        s"Local NLP output is missing the last committed Spark batch $id"))
    } else {
      val published = Using.resource(Files.list(output)) { paths =>
        paths.iterator().asScala.exists(_.getFileName.toString.startsWith("batch-"))
      }
      require(!published && lastCommit.isEmpty,
        "Local NLP output/checkpoint already contains unbound batches; keep the old root and choose a fresh root")
      if (initialize) {
        val pending = Files.createTempFile(output, ".pending-binding-", ".json")
        try {
          Files.writeString(pending, binding)
          Files.move(pending, marker, StandardCopyOption.ATOMIC_MOVE)
        } finally Files.deleteIfExists(pending)
      }
    }
  }

  /** Publish one complete micro-batch. Chunks stay in staging until the atomic move. */
  private[reviewlens] def writeLocalBatch(spark: SparkSession, directory: Path, id: Long,
      chunks: => Iterator[Vector[FeedbackPipeline.Enriched]]): Unit = {
    import spark.implicits._
    val finalPath = directory.resolve(f"batch-$id%020d")
    if (!Files.exists(finalPath)) {
      val temporary = directory.resolve(s".pending-${UUID.randomUUID()}")
      try {
        val input = chunks.buffered
        val records = if (input.hasNext) input else Iterator.single(Vector.empty[FeedbackPipeline.Enriched])
        records.foreach { rows =>
          spark.createDataset(rows).coalesce(1).write.mode("append")
            .option("ignoreNullFields", "false").json(temporary.toString)
        }
        Files.move(temporary, finalPath, StandardCopyOption.ATOMIC_MOVE)
      } finally if (Files.exists(temporary)) {
        Using.resource(Files.walk(temporary))(_.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists))
      }
    }
  }

  def main(args: Array[String]): Unit = {
    val topic = args.headOption.getOrElse("reviews")
    val broker = sys.env.get("REVIEWLENS_KAFKA_BOOTSTRAP").orElse(sys.env.get("KAFKA_BOOTSTRAP_SERVERS"))
      .getOrElse("127.0.0.1:9092")
    val offset = sys.env.getOrElse("REVIEWLENS_KAFKA_START", "latest")
    val sink = sys.env.getOrElse("REVIEWLENS_STREAM_SINK", "mongodb")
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
    val checkpoint = root.resolve("checkpoint")
    checkLocalBinding(checkpoint, target, broker, topic)
    val settings = FeedbackPipeline.fromEnvironment()

    // Create the models outside foreachBatch so each trigger reuses the same instances.
    Using.resource(FeedbackPipeline.open(spark, settings)) { pipeline =>
      val query = reviews(spark, broker, topic, offset, settings.maxBatchRows)
        .writeStream.option("checkpointLocation", checkpoint.toString)
        .trigger(Trigger.ProcessingTime(sys.env.getOrElse("REVIEWLENS_NLP_TRIGGER", "1 second")))
        // On restart, skip inference and writing for any batch whose directory was committed.
        .foreachBatch { (batch: DataFrame, id: Long) =>
          checkLocalBinding(checkpoint, target, broker, topic, initialize = true)
          writeLocalBatch(spark, target, id, pipeline.processChunks(batch).map(_.records))
        }.start()
      try query.awaitTermination() finally if (query.isActive) query.stop()
    }
  }

  private def streamToMongo(spark: SparkSession, broker: String, topic: String, offset: String): Unit = {
    spark.sparkContext.setLogLevel("WARN")
    val query = readReviews(spark, broker, topic, offset, None).drop("_arrival_ms").writeStream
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
    try query.awaitTermination() finally if (query.isActive) query.stop()
  }
}
