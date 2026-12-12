package reviewlens.nlp

import java.nio.charset.StandardCharsets.UTF_8
import java.sql.Timestamp
import java.nio.file.Files
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import reviewlens.nlp.aos.T5Projection
import reviewlens.nlp.sentiment.ReviewSentiment
import reviewlens.streaming.KafkaStreamConsumer
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

/** Protects grounded offsets, binary records, stable IDs and fallback statuses.
  * Checks atomic local replay and runs Amazon sentiment inside a finite micro-batch.
  */
object FeedbackPipelineTest {
  import FeedbackPipeline._

  def main(args: Array[String]): Unit = {
    require(args.length <= 1, "Optional argument: extracted Amazon model directory")
    verifyAliasConfiguration()
    val spark = SparkSession.builder().appName("ReviewLens feedback pipeline regression").master("local[2]")
      .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      verifyFeedbackAndReplay(spark)
      verifyStreamingSentiment(spark, args.headOption.getOrElse(FeedbackPipeline.fromEnvironment().amazonModel))
    } finally spark.stop()
  }

  private def verifyAliasConfiguration(): Unit = {
    assert(Settings().aliases == defaultAliases)
    assert(fromEnvironment(Map.empty).aliases == defaultAliases)
    assert(defaultAliases.size == 42)
    assert(defaultAliases.keySet.intersect(defaultAliases.values.toSet).isEmpty)
    assert(defaultAliases.forall { case (alias, target) =>
      canonicalFeature(alias) == alias && canonicalFeature(target) == target
    })
    val file = Files.createTempFile("reviewlens-feature-aliases", ".tsv")
    val env = Map("REVIEWLENS_FEATURE_ALIASES" -> file.toString)
    try {
      Files.writeString(file, "# Custom dictionary\n\n  My  FEATURE \t Canonical  Label  \n", UTF_8)
      assert(fromEnvironment(env).aliases == Map("my feature" -> "canonical label"))

      Seq(
        "test\tfirst\nTEST\tsecond\n" -> "conflicting targets",
        "first\tsecond\nsecond\tthird\n" -> "points to another alias",
        "first\tsecond\nsecond\tfirst\n" -> "points to another alias",
        "same\tSAME\n" -> "points to another alias",
        "first\tsecond\t\n" -> "separated by one tab"
      ).foreach { case (contents, message) =>
        Files.writeString(file, contents, UTF_8)
        assert(Try(fromEnvironment(env)).failed.get.getMessage.contains(message))
      }
    } finally Files.deleteIfExists(file)
  }

  private def verifyFeedbackAndReplay(spark: SparkSession): Unit = {
    def project(text: String, raw: String) =
      T5Projection.project("fixture-id","parent",text,raw)

    val repeat = "The camera is good. Put the camera in the bag."
    val recovered = project(repeat,"camera:good:positive")
    assert(recovered.retained.head.target.exists(s=>repeat.substring(s.start,s.end)=="camera" && s.start==4))
    assert(project("Camera is good. Camera is good.","camera:good:positive").retained.isEmpty)
    assert(project("The USB‑C port stopped working.","USB-C port:stopped working:negative").retained.size==1)
    val expectation = "I expected the battery to be terrible, but it lasts all day."
    assert(project(expectation,"battery:terrible:negative").native.head.reason=="contrasted_expectation")
    assert(project("The battery is not bad.","battery:not bad:positive").retained.size==1)
    assert(project("It has a USB-C port.","USB-C port:USB-C:positive").retained.isEmpty)
    assert(project("It has a battery.","battery:has:neutral").retained.isEmpty)
    assert(project("Camera is fine.","camera:wonderful:positive").retained.isEmpty)

    val text="The display is good but flickers."
    val original = Original(
      "fixture-id",
      "child",
      "parent",
      "user",
      4,
      "Title",
      text,
      1000L,
      new Timestamp(1000L),
      None,
      true,
      "test-brand",
      "smartphone"
    )
    val input = Prepared(original,text)
    val evidence = Evidence("feature_scored",false,project(text,"display:good:positive,display:flickers:negative"),"",text)
    val result = resolve(input,evidence,None,attempted=false,defaultAliases)
    assert(result.review.brand == "test-brand")
    assert(result.review.product_type == "smartphone")
    assert(result.feedback.forall(f =>
      f.brand == original.brand &&
      f.product_type == original.product_type
    ))
    assert(result.review==original && result.feedback.size==2 && result.feedback.map(_.sentiment).toSet==Set("positive","negative"))
    assert(result.feedback.forall(_.feature_normalized.contains("screen")) && result.feedback.forall(_.feature_raw.contains("display")))
    assert(result.feedback.forall(r => text.substring(r.opinion_start.get,r.opinion_end.get)==r.opinion.get))
    assert(result.feedback.map(_.feedback_id).distinct.size==2)
    assert(result==resolve(input,evidence,None,attempted=false,defaultAliases))
    def feature(aspect: String, aliases: Map[String,String] = defaultAliases): Feedback = {
      val body = s"The $aspect is excellent."
      val raw = s"$aspect:excellent:positive"
      val projected = project(body, raw)
      assert(projected.retained.size == 1)
      resolve(Prepared(original.copy(text = body), body),
        Evidence("feature_scored", false, projected, raw, body), None, false, aliases).feedback.head
    }
    Seq(
      "  TOUCH   Screen  " -> "touchscreen",
      "touch pad" -> "touchpad",
      "Track Pad" -> "touchpad",
      "Mic" -> "microphone",
      "NOISE CANCELLING" -> "noise cancellation",
      "Bluetooth connectivity" -> "bluetooth connection",
      "BATTERY   LIFE" -> "battery",
      "phone battery" -> "battery",
      "Display" -> "screen",
      "Unknown   Feature" -> "unknown feature",
      "Bluetooth range" -> "bluetooth range",
      "Volume" -> "volume",
      "Sound" -> "sound",
      "Shock prevention" -> "shock prevention",
      "Earcup" -> "earcup",
      "Remote control" -> "remote control",
      "SSID network name" -> "ssid network name"
    ).foreach { case (aspect, expected) =>
      val normalized = feature(aspect)
      val baseline = feature(aspect, Map.empty)
      assert(normalized.feature_raw.contains(aspect.strip()))
      assert(normalized.feature_normalized.contains(expected))
      assert(normalized.copy(feature_normalized = baseline.feature_normalized) == baseline)
      assert(feature(expected).feature_normalized.contains(expected))
    }
    val cue = Evidence("insufficient_evidence",false,project("Died after two months.","Died after two months:negative"),"")
    assert(fallbackIndices(Vector(evidence,cue,Evidence("empty_text",false,EmptyProjection,""),
      Evidence("inference_failure",false,EmptyProjection,""))) == Vector(1,3))
    val general = resolve(input,cue,Some("negative"),attempted=true,defaultAliases)
    assert(general.feedback.head.brand == original.brand)
    assert(general.feedback.head.product_type == original.product_type)
    assert(general.feedback.head.fallback_reason.contains("targetless_complaint") && general.feedback.head.feature_raw.isEmpty)
    assert(general.feedback.head.feature_normalized.isEmpty)
    assert(general.feedback.head.opinion.isEmpty && general.feedback.head.feedback_type=="general")
    assert(general == resolve(input,cue,Some("negative"),attempted=true,Map.empty))
    val failed = resolve(input,cue,None,attempted=true,defaultAliases)
    assert(failed.feedback.isEmpty && failed.review==original && failed.fallback_status=="inference_failure")
    val primaryFailure = resolve(input,Evidence("inference_failure",false,EmptyProjection,""),Some("negative"),true,defaultAliases)
    assert(primaryFailure.t5_status=="inference_failure" && primaryFailure.feedback.head.fallback_reason.contains("t5_inference_failure"))
    assert(TextPreprocessor.preprocess("<b>not bad 👍</b> USB-C!") == "not bad 👍 USB-C!")
    val directory = Files.createTempDirectory("reviewlens-feedback-retry")
    try {
      val injected = Iterator.single(Vector(result)) ++ Iterator.single(Vector(general)).map { _ =>
        throw new IllegalStateException("chunk failure")
      }
      assert(Try(KafkaStreamConsumer.writeLocalBatch(spark, directory, 7L, injected)).failed.get.getMessage == "chunk failure")
      assert(!Files.exists(directory.resolve(f"batch-${7L}%020d")))
      Using.resource(Files.list(directory))(paths => assert(paths.count() == 0))
      KafkaStreamConsumer.writeLocalBatch(spark, directory, 7L, Iterator(Vector(result), Vector(general)))
      KafkaStreamConsumer.writeLocalBatch(spark, directory, 7L, sys.error("committed replay consumed input"))
      val files = Using.resource(Files.walk(directory))(_.iterator().asScala
        .filter(p => p.getFileName.toString.endsWith(".json")).toVector)
      assert(files.size==2)
      val committed = files.map(Files.readString(_)).mkString
      assert(committed.contains("\"fixture-id\"") && result.feedback.forall(f=>committed.contains(f.feedback_id)))
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      val savedGeneral = committed.linesIterator.map(mapper.readTree(_: String))
        .map(_.path("feedback").path(0)).find(_.path("feedback_type").asText() == "general").get
      assert(savedGeneral.path("feature_raw").isNull && savedGeneral.path("feature_normalized").isNull &&
        savedGeneral.path("opinion_start").isNull)

      val fresh = Files.createDirectory(directory.resolve("fresh"))
      val checkpoint = Files.createDirectory(directory.resolve("checkpoint"))
      Files.writeString(checkpoint.resolve("metadata"), """{"id":"first-query"}""")
      KafkaStreamConsumer.checkLocalBinding(checkpoint, fresh, "broker", "topic", initialize = true)
      KafkaStreamConsumer.checkLocalBinding(checkpoint, fresh, "broker", "topic")
      assert(Try(KafkaStreamConsumer.checkLocalBinding(checkpoint, fresh, "broker", "other-topic")).isFailure)
      assert(Try(KafkaStreamConsumer.checkLocalBinding(checkpoint, directory, "broker", "topic")).isFailure)
      Files.writeString(checkpoint.resolve("metadata"), """{"id":"different-query"}""")
      assert(Try(KafkaStreamConsumer.checkLocalBinding(checkpoint, fresh, "broker", "topic")).isFailure)
    } finally {
      Using.resource(Files.walk(directory))(_.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists))
    }
    println("PASS feedback regression: offsets, contrast, binary projection, normalization, retry IDs and failure preservation")
  }

  private def verifyStreamingSentiment(spark: SparkSession, amazonModel: String): Unit = {
    val root = Files.createTempDirectory("reviewlens-sentiment-stream")
    val input = Files.createDirectory(root.resolve("input"))
    val source = Seq(
      """{"review_id":"a","text":"Excellent battery.","nlp_text":"Excellent battery."}""",
      """{"review_id":"b","text":"Died after two months.","nlp_text":"Died after two months."}""",
      """{"review_id":"c","text":"","nlp_text":""}""")
    Files.write(input.resolve("reviews.jsonl"), source.asJava, UTF_8)
    try {
      val schema = spark.read.json(input.toString).schema
      val empty = spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)
      val model = ReviewSentiment.load(empty, amazonModel)
      val stream = spark.readStream.schema(schema).json(input.toString)
      val seen = new java.util.concurrent.atomic.AtomicBoolean(false)
      val query = stream.writeStream.trigger(Trigger.AvailableNow())
        .option("checkpointLocation", root.resolve("checkpoint").toString)
        .foreachBatch { (batch: DataFrame, _: Long) =>
          val results = model.transform(batch)
            .select("review_id", "text", "sentiment_status", "sentiment_raw_label", "sentiment_score")
            .collect().map(row => row.getString(0) -> row).toMap
          require(results.keySet == Set("a", "b", "c"))
          require(results("a").getString(1) == "Excellent battery." && results("a").getString(2) == "scored")
          require(model.labels.contains(results("a").getString(3)) && !results("a").isNullAt(4))
          require(results("a").getString(3).equalsIgnoreCase("positive"))
          require(results("b").getString(2) == "scored" && results("b").getString(3).equalsIgnoreCase("negative"))
          require(results("c").getString(2) == "empty_text" && results("c").isNullAt(3) && results("c").isNullAt(4))
          seen.set(true)
        }.start()
      try require(query.awaitTermination(120000) && seen.get(), "Streaming fixture did not finish")
      finally if (query.isActive) query.stop()
      println("PASS: Amazon model scored positive and negative fixtures in foreachBatch and preserved blank-input status")
    } finally {
      Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists))
    }
  }
}
