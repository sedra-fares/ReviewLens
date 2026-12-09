package reviewlens.streaming

import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.util.UUID
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import reviewlens.nlp.FeedbackPipeline
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Reads the existing review contract from Kafka and attaches NLP feedback in
  * Structured Streaming. The current sink writes local JSON. MongoDB is a future
  * destination for the enriched records.
  */
object KafkaStreamConsumer {
  /** Preserves ReviewSchema and ReviewValidator, adding Kafka arrival time for
    * benchmarking and an offset limit to bound driver-side inference.
    */
  def reviews(spark: SparkSession, broker: String, topic: String, offset: String, maxRows: Int): DataFrame = {
    val kafka = spark.readStream.format("kafka").option("kafka.bootstrap.servers",broker)
      .option("subscribe",topic).option("startingOffsets",offset).option("maxOffsetsPerTrigger",maxRows).load()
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
    val root = Paths.get(sys.env.getOrElse("REVIEWLENS_NLP_OUTPUT",s"artifacts/live_nlp/$topic"))
    Files.createDirectories(root)
    val settings = FeedbackPipeline.fromEnvironment()
    val spark = SparkSession.builder.appName("ReviewLens Kafka NLP").master(sys.env.getOrElse("REVIEWLENS_SPARK_MASTER","local[2]"))
      .config("spark.sql.session.timeZone","UTC").getOrCreate()
    // Create the models outside foreachBatch so each trigger reuses the same instances.
    try Using.resource(FeedbackPipeline.open(spark,settings)) { pipeline =>
      val target = Files.createDirectories(root.resolve("batches"))
      val query = reviews(spark,broker,topic,sys.env.getOrElse("REVIEWLENS_KAFKA_START","latest"),settings.maxBatchRows)
        .writeStream.option("checkpointLocation",root.resolve("checkpoint").toString)
        .trigger(Trigger.ProcessingTime(sys.env.getOrElse("REVIEWLENS_NLP_TRIGGER","1 second")))
        // A micro-batch is a bounded DataFrame that can use the local JVM model and
        // Spark NLP stage. After a restart, a committed batch can skip inference and
        // writing if Spark had not yet recorded its offset commit.
        .foreachBatch { (batch: DataFrame, id: Long) =>
          val committed = target.resolve(f"batch-$id%020d")
          if (!Files.exists(committed)) {
            val rows = pipeline.enrich(batch)
            // Commit even an empty accepted batch as a replay marker.
            writeLocalBatch(spark,target,id,rows)
          }
        }.start()
      try query.awaitTermination() finally if (query.isActive) query.stop()
    } finally spark.stop()
  }
}
