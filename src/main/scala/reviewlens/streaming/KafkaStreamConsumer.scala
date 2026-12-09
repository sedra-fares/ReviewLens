
package reviewlens.streaming

import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.util.UUID
import com.fasterxml.jackson.databind.ObjectMapper

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

import org.mongodb.scala.MongoClient
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{ReplaceOneModel, ReplaceOptions}

import reviewlens.nlp.FeedbackPipeline

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

object KafkaStreamConsumer {

  // 1. Kafka consumption and review validation

  def reviews(
               spark: SparkSession,
               broker: String,
               topic: String,
               offset: String,
               maxRows: Int
             ): DataFrame = {
    readReviews(spark, broker, topic, offset, Some(maxRows))
  }

  private def readReviews(
                           spark: SparkSession,
                           broker: String,
                           topic: String,
                           offset: String,
                           maxRows: Option[Int]
                         ): DataFrame = {

    val source = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", broker)
      .option("subscribe", topic)
      .option("startingOffsets", offset)

    maxRows.foreach(rows =>
      source.option("maxOffsetsPerTrigger", rows)
    )

    val kafka = source.load()

    val parsed = kafka.select(
      from_json(
        col("value").cast("string"),
        ReviewSchema.schema
      ).as("review"),
      unix_millis(col("timestamp")).as("_arrival_ms")
    ).select("review.*", "_arrival_ms")

    ReviewValidator.validate(parsed)
  }

  // 2. Load and validate the static product catalog

  private def loadProducts(
                            spark: SparkSession
                          ): DataFrame = {

    val productsPath = sys.env.getOrElse(
      "PRODUCTS_DATA_PATH",
      "data/processed/products.jsonl"
    )

    val productSchema = StructType(Seq(
      StructField("parent_asin", StringType, false),
      StructField("brand", StringType, false),
      StructField("product_type", StringType, false)
    ))

    val products = spark.read
      .schema(productSchema)
      .option("mode", "FAILFAST")
      .json(productsPath)
      .cache()

    try {

      val total = products.count()

      require(
        total > 0,
        "Product catalog is empty"
      )

      val unique = products
        .select("parent_asin")
        .distinct()
        .count()

      require(
        unique == total,
        "Duplicate parent_asin values in product catalog"
      )

      val invalid = products.filter(
        col("parent_asin").isNull ||
          col("brand").isNull ||
          col("product_type").isNull ||
          length(trim(col("parent_asin"))) === 0 ||
          length(trim(col("brand"))) === 0 ||
          length(trim(col("product_type"))) === 0
      ).count()

      require(
        invalid == 0,
        "Invalid product metadata detected"
      )

      println("\n===== Static Product Metadata =====")
      println(s"Product catalog: $productsPath")
      println(s"Loaded products: $total")
      println(s"Unique products: $unique")
      println(s"Invalid products: $invalid")

      products

    } catch {
      case scala.util.control.NonFatal(error) =>
        products.unpersist()
        throw error
    }
  }

  // 3. Stream-static metadata enrichment

  private def enrichReviews(
                             reviews: DataFrame,
                             products: DataFrame
                           ): DataFrame = {

    reviews.join(
      broadcast(products),
      Seq("parent_asin"),
      "left"
    )
  }

  private def validateEnrichment(
                                  batch: DataFrame,
                                  batchId: Long
                                ): Unit = {

    val total = batch.count()

    val unmatched = batch.filter(
      col("brand").isNull ||
        col("product_type").isNull
    ).count()

    println(s"\n===== Enrichment Batch $batchId =====")
    println(s"Total reviews: $total")
    println(s"Enriched reviews: ${total - unmatched}")
    println(s"Unmatched reviews: $unmatched")

    require(
      unmatched == 0,
      "Reviews without matching product metadata detected"
    )
  }

  // 4. Local NLP checkpoint binding

  private val json = new ObjectMapper()

  private[reviewlens] def checkLocalBinding(
                                             checkpoint: Path,
                                             output: Path,
                                             broker: String,
                                             topic: String,
                                             initialize: Boolean = false
                                           ): Unit = {

    val marker = output.resolve(".reviewlens-checkpoint.json")
    val metadata = checkpoint.resolve("metadata")
    val commits = checkpoint.resolve("commits")

    lazy val lastCommit =
      if (!Files.isDirectory(commits)) None
      else Using.resource(Files.list(commits)) { paths =>
        paths.iterator().asScala
          .flatMap(_.getFileName.toString.toLongOption)
          .maxOption
      }

    def binding: String = {

      require(
        Files.isRegularFile(metadata),
        "Local NLP batch markers require their original Spark checkpoint"
      )

      val id = json
        .readTree(Files.readString(metadata))
        .path("id")
        .textValue()

      require(
        id != null && id.nonEmpty,
        "Spark checkpoint metadata has no query ID"
      )

      json.createObjectNode()
        .put("query_id", id)
        .put("checkpoint", checkpoint.toRealPath().toString)
        .put("output", output.toRealPath().toString)
        .put("broker", broker)
        .put("topic", topic)
        .toString
    }

    if (Files.exists(marker)) {

      require(
        Files.readString(marker) == binding,
        "Local NLP output and checkpoint/source do not match"
      )

      if (!initialize) {
        lastCommit.foreach { id =>
          require(
            Files.isDirectory(
              output.resolve(f"batch-$id%020d")
            ),
            s"Local NLP output is missing the last committed Spark batch $id"
          )
        }
      }

    } else {

      val published =
        Using.resource(Files.list(output)) { paths =>
          paths.iterator().asScala.exists(
            _.getFileName.toString.startsWith("batch-")
          )
        }

      require(
        !published && lastCommit.isEmpty,
        "Local NLP output/checkpoint already contains unbound batches; keep the old root and choose a fresh root"
      )

      if (initialize) {

        val pending = Files.createTempFile(
          output,
          ".pending-binding-",
          ".json"
        )

        try {
          Files.writeString(pending, binding)

          Files.move(
            pending,
            marker,
            StandardCopyOption.ATOMIC_MOVE
          )

        } finally {
          Files.deleteIfExists(pending)
        }
      }
    }
  }

  // 5. Atomic local NLP batch output

  private[reviewlens] def writeLocalBatch(
                                           spark: SparkSession,
                                           directory: Path,
                                           id: Long,
                                           chunks: => Iterator[Vector[FeedbackPipeline.Enriched]]
                                         ): Unit = {

    import spark.implicits._

    val finalPath =
      directory.resolve(f"batch-$id%020d")

    if (!Files.exists(finalPath)) {

      val temporary =
        directory.resolve(s".pending-${UUID.randomUUID()}")

      try {

        val input = chunks.buffered

        val records =
          if (input.hasNext) input
          else Iterator.single(
            Vector.empty[FeedbackPipeline.Enriched]
          )

        records.foreach { rows =>

          spark.createDataset(rows)
            .coalesce(1)
            .write
            .mode("append")
            .option("ignoreNullFields", "false")
            .json(temporary.toString)
        }

        Files.move(
          temporary,
          finalPath,
          StandardCopyOption.ATOMIC_MOVE
        )

      } finally {

        if (Files.exists(temporary)) {

          Using.resource(Files.walk(temporary)) {
            _.iterator().asScala.toVector.reverse
              .foreach(Files.deleteIfExists)
          }
        }
      }
    }
  }

  // 6. Console testing mode

  private def streamToConsole(
                               spark: SparkSession,
                               broker: String,
                               topic: String,
                               offset: String,
                               products: DataFrame
                             ): Unit = {

    val enriched = enrichReviews(
      readReviews(spark, broker, topic, offset, None),
      products
    ).drop("_arrival_ms")

    enriched.printSchema()

    val query = enriched.writeStream
      .outputMode("append")
      .option(
        "checkpointLocation",
        sys.env.getOrElse(
          "REVIEWLENS_CONSOLE_CHECKPOINT",
          s"data/checkpoints/${topic}_console"
        )
      )
      .foreachBatch { (batch: DataFrame, id: Long) =>

        val cached = batch.cache()

        try {

          validateEnrichment(cached, id)

          cached.select(
            "review_id",
            "parent_asin",
            "brand",
            "product_type",
            "rating",
            "review_datetime"
          ).show(30, false)

        } finally {
          cached.unpersist()
        }
      }
      .start()

    try query.awaitTermination()
    finally if (query.isActive) query.stop()
  }

  // 7. Local NLP processing mode

  private def streamToLocalJson(
                                 spark: SparkSession,
                                 broker: String,
                                 topic: String,
                                 offset: String,
                                 products: DataFrame
                               ): Unit = {

    val root = Paths.get(
      sys.env.getOrElse(
        "REVIEWLENS_NLP_OUTPUT",
        s"artifacts/live_nlp/$topic"
      )
    )

    val target =
      Files.createDirectories(root.resolve("batches"))

    val checkpoint = root.resolve("checkpoint")

    checkLocalBinding(
      checkpoint,
      target,
      broker,
      topic
    )

    val settings = FeedbackPipeline.fromEnvironment()

    Using.resource(
      FeedbackPipeline.open(spark, settings)
    ) { pipeline =>

      val enriched = enrichReviews(
        reviews(
          spark,
          broker,
          topic,
          offset,
          settings.maxBatchRows
        ),
        products
      )

      val query = enriched.writeStream
        .outputMode("append")
        .option(
          "checkpointLocation",
          checkpoint.toString
        )
        .trigger(
          Trigger.ProcessingTime(
            sys.env.getOrElse(
              "REVIEWLENS_NLP_TRIGGER",
              "1 second"
            )
          )
        )
        .foreachBatch { (batch: DataFrame, id: Long) =>

          checkLocalBinding(
            checkpoint,
            target,
            broker,
            topic,
            initialize = true
          )

          val cached = batch.cache()

          try {

            writeLocalBatch(
              spark,
              target,
              id,
              {
                validateEnrichment(cached, id)
                pipeline.processChunks(cached).map(_.records)
              }
            )

          } finally {
            cached.unpersist()
          }
        }
        .start()

      try query.awaitTermination()
      finally if (query.isActive) query.stop()
    }
  }

  // 8. MongoDB storage mode

  private def streamToMongo(
                             spark: SparkSession,
                             broker: String,
                             topic: String,
                             offset: String,
                             products: DataFrame
                           ): Unit = {

    val enriched = enrichReviews(
      readReviews(spark, broker, topic, offset, None),
      products
    ).drop("_arrival_ms")

    val query = enriched.writeStream
      .outputMode("append")
      .foreachBatch { (batch: DataFrame, id: Long) =>

        val cached = batch.cache()

        try {

          validateEnrichment(cached, id)

          cached.show(3, false)

          cached.toJSON.foreachPartition(
            (jsonIterator: Iterator[String]) => {

              if (jsonIterator.hasNext) {

                val mongoUri = sys.env.getOrElse(
                  "MONGODB_URI",
                  throw new RuntimeException(
                    "MONGODB_URI is not configured"
                  )
                )

                val client = MongoClient(mongoUri)

                try {

                  val collection = client
                    .getDatabase("reviewlens")
                    .getCollection(
                      sys.env.getOrElse(
                        "MONGODB_COLLECTION",
                        "reviews"
                      )
                    )

                  jsonIterator.grouped(500).foreach {
                    jsonBatch =>

                      val documents = jsonBatch.map(
                        value => Document(value)
                      ).toList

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

                      val result = Await.result(
                        collection
                          .bulkWrite(operations)
                          .toFuture(),
                        30.seconds
                      )

                      println(
                        s"Processed ${documents.size} reviews using upsert. " +
                          s"Matched: ${result.getMatchedCount}, " +
                          s"Modified: ${result.getModifiedCount}, " +
                          s"Upserted: ${result.getUpserts.size}"
                      )
                  }

                } finally {
                  client.close()
                }
              }
            }
          )

        } finally {
          cached.unpersist()
        }
      }
      .option(
        "checkpointLocation",
        sys.env.getOrElse(
          "SPARK_CHECKPOINT_LOCATION",
          "data/checkpoints/reviews"
        )
      )
      .start()

    println("Kafka stream started!")

    try query.awaitTermination()
    finally if (query.isActive) query.stop()
  }

  // 9. Main execution

  def main(args: Array[String]): Unit = {

    val topic = args.headOption.getOrElse("reviews")

    val broker = sys.env
      .get("REVIEWLENS_KAFKA_BOOTSTRAP")
      .orElse(sys.env.get("KAFKA_BOOTSTRAP_SERVERS"))
      .getOrElse("127.0.0.1:9092")

    val sink = args.lift(1).getOrElse(
      sys.env.getOrElse(
        "REVIEWLENS_STREAM_SINK",
        "mongodb"
      )
    )

    val offset = args.lift(2).getOrElse(
      sys.env.getOrElse(
        "REVIEWLENS_KAFKA_START",
        "latest"
      )
    )

    require(
      Set("console", "mongodb", "local-json").contains(sink),
      "Sink must be console, mongodb or local-json"
    )

    require(
      Set("earliest", "latest").contains(offset),
      "Starting offsets must be earliest or latest"
    )

    val defaultMaster =
      if (sink == "local-json") "local[2]"
      else "local[*]"

    val spark = SparkSession.builder()
      .appName("ReviewLens Kafka Streaming")
      .master(
        sys.env.getOrElse(
          "REVIEWLENS_SPARK_MASTER",
          defaultMaster
        )
      )
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("\n===== ReviewLens Streaming Configuration =====")
      println(s"Kafka broker: $broker")
      println(s"Kafka topic: $topic")
      println(s"Sink mode: $sink")
      println(s"Starting offsets: $offset")

      val products = loadProducts(spark)

      try {

        sink match {

          case "console" =>
            streamToConsole(
              spark, broker, topic, offset, products
            )

          case "mongodb" =>
            streamToMongo(
              spark, broker, topic, offset, products
            )

          case "local-json" =>
            streamToLocalJson(
              spark, broker, topic, offset, products
            )
        }

      } finally {
        products.unpersist()
      }

    } finally {
      spark.stop()
    }
  }
}
