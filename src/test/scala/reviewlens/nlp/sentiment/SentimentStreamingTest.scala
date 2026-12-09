package reviewlens.nlp.sentiment

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.Trigger

/** Exercises real Amazon inference in a finite Spark micro-batch and checks that
  * the language-aware adapter preserves review IDs and its explicit routing statuses.
  */
object SentimentStreamingTest {
  def main(args: Array[String]): Unit = {
    require(args.length <= 1, "Optional argument: extracted Amazon model directory")
    val root = Files.createTempDirectory("reviewlens-sentiment-stream")
    val input = Files.createDirectory(root.resolve("input"))
    val source = Seq(
      """{"review_id":"a","text":"Excellent battery.","nlp_text":"Excellent battery.","language_code":"eng"}""",
      """{"review_id":"b","text":"No funciona.","nlp_text":"No funciona.","language_code":"spa"}""",
      """{"review_id":"c","text":"OK","nlp_text":"OK","language_code":"uncertain"}""",
      """{"review_id":"d","text":"","nlp_text":"","language_code":"eng"}""")
    Files.write(input.resolve("reviews.jsonl"), source.asJava, UTF_8)
    val spark = SparkSession.builder().appName("ReviewLens sentiment foreachBatch test")
      .master("local[2]").config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val schema = spark.read.json(input.toString).schema
      val empty = spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)
      val model = ReviewSentiment.load(empty, args.headOption)
      val stream = spark.readStream.schema(schema).json(input.toString)
      val seen = new java.util.concurrent.atomic.AtomicBoolean(false)
      val query = stream.writeStream.trigger(Trigger.AvailableNow())
        .option("checkpointLocation", root.resolve("checkpoint").toString)
        .foreachBatch { (batch: DataFrame, _: Long) =>
          val results = model.transform(batch)
            .select("review_id", "text", "sentiment_status", "sentiment_raw_label", "sentiment_score")
            .collect().map(row => row.getString(0) -> row).toMap
          require(results.keySet == Set("a", "b", "c", "d"))
          require(results("a").getString(1) == "Excellent battery." && results("a").getString(2) == "scored")
          require(model.labels.contains(results("a").getString(3)) && !results("a").isNullAt(4))
          require(results("b").getString(2) == "unsupported_language")
          require(results("c").getString(2) == "uncertain_language")
          require(results("d").getString(2) == "empty_text")
          require(Seq("b", "c", "d").forall(id => results(id).isNullAt(3) && results(id).isNullAt(4)))
          seen.set(true)
        }.start()
      try require(query.awaitTermination(120000) && seen.get(), "Streaming fixture did not finish")
      finally if (query.isActive) query.stop()
      println("PASS: Amazon model scored an English row in foreachBatch, preserving IDs and routing statuses")
    } finally {
      try spark.stop()
      finally {
        val files = Files.walk(root)
        try files.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists)
        finally files.close()
      }
    }
  }
}
