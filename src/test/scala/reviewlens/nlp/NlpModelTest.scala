package reviewlens.nlp

import java.util.Locale
import ai.onnxruntime.{OrtEnvironment, OrtProvider}
import com.fasterxml.jackson.databind.JsonNode
import com.johnsnowlabs.nlp.DocumentAssembler
import com.johnsnowlabs.nlp.annotators.Tokenizer
import org.apache.spark.ml.Pipeline
import org.apache.spark.sql.SparkSession
import org.jsoup.Jsoup
import reviewlens.nlp.aos.T5Jvm
import reviewlens.nlp.sentiment.ReviewSentiment
import scala.io.Source
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Checks the runtime and both pinned inference models with synthetic reviews. */
object NlpModelTest {
  def main(args: Array[String]): Unit = {
    require(args.length <= 1, "Optional argument: extracted Amazon model directory")
    val settings = FeedbackPipeline.fromEnvironment()
    val spark = SparkSession.builder().appName("ReviewLens NLP model regression").master("local[2]")
      .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      verifyRuntime(spark)
      verifyT5Parity(settings)
      verifyAmazonCasing(spark, args.headOption.getOrElse(settings.amazonModel))
    } finally spark.stop()
  }

  private def ids(row: JsonNode, field: String): Vector[Long] =
    row.get(field).elements.asScala.map(_.asLong()).toVector

  private def verifyRuntime(spark: SparkSession): Unit = {
    import spark.implicits._

    val text = Jsoup.parse("<p>Battery drains fast.</p>").text()
    val input = Seq(text).toDF("text")
    val document = new DocumentAssembler().setInputCol("text").setOutputCol("document")
    val tokenizer = new Tokenizer().setInputCols("document").setOutputCol("token")
    val pipeline = new Pipeline().setStages(Array(document, tokenizer)).fit(input)
    val row = pipeline.transform(input)
      .selectExpr("document.result", "token.result")
      .head()

    val documents = row.getSeq[String](0)
    val tokens = row.getSeq[String](1)
    require(documents == Seq("Battery drains fast."), s"Unexpected document: $documents")
    require(tokens == Seq("Battery", "drains", "fast", "."), s"Unexpected tokens: $tokens")

    val providers = OrtEnvironment.getAvailableProviders()
    require(providers.contains(OrtProvider.CPU), s"ONNX CPU provider unavailable: $providers")
    val artifact = classOf[DocumentAssembler].getProtectionDomain.getCodeSource.getLocation
    println(s"Spark ${spark.version}, Scala ${util.Properties.versionNumberString}, " +
      s"Java ${sys.props("java.version")}, architecture ${sys.props("os.arch")}")
    println(s"Spark NLP JAR: ${new java.io.File(artifact.toURI).getName}")
    println(s"ONNX Runtime providers: $providers")
    println(s"PASS: Jsoup parsed the input and Spark NLP produced ${tokens.mkString(", ")}")
  }

  private def verifyT5Parity(settings: FeedbackPipeline.Settings): Unit = {
    val fixtures = Using.resource(Source.fromResource("t5-parity-fixtures.jsonl")) { source =>
      source.getLines().map(T5Jvm.mapper.readTree(_: String)).toVector
    }
    require(fixtures.nonEmpty, "No pinned synthetic T5 fixtures")
    Using.resource(new T5Jvm(settings.threads, graphDirectory = settings.graphs, tokenizerFile = settings.tokenizer)) { model =>
      val results = model.predict(fixtures.map(_.get("text").asText())).rows
      require(results.size == fixtures.size)
      fixtures.zip(results).zipWithIndex.foreach { case ((fixture, result), index) =>
        require(result.input.ids == ids(fixture, "input_ids"), s"T5 tokenizer mismatch in case $index")
        require(result.generated == ids(fixture, "generated"), s"T5 generation mismatch in case $index")
        require(result.raw == fixture.get("raw").asText(), s"T5 text decoding mismatch in case $index")
      }
      println(s"PASS T5 FP32 tokenizer, generation and decoding parity on ${fixtures.size} synthetic fixtures")
    }
  }

  private def verifyAmazonCasing(spark: SparkSession, amazonModel: String): Unit = {
    import spark.implicits._
    val fixture = Vector(
      "Excellent battery life. I love this CAMERA! 👍",
      "The HDMI adapter BROKE. I do NOT recommend it. 😡",
      "<b>Great USB-C hub!</b><br>Works exactly as advertised &amp; feels sturdy. 😊",
      "I didn't expect it to work, but it works perfectly.",
      "The picture is GREAT, but the charger keeps disconnecting.",
      "This is NOT compatible with my MacBook."
    ).zipWithIndex.flatMap { case (text, index) =>
      Seq(("mixed_case", text), ("lowercase", text.toLowerCase(Locale.ROOT)),
        ("uppercase", text.toUpperCase(Locale.ROOT))).map { case (variant, content) =>
        (index, variant, content)
      }
    }.toDF("review_id", "variant", "text")
    val input = TextPreprocessor.transform(fixture)
    val production = ReviewSentiment.load(input, amazonModel)
    require(!production.caseSensitive)
    require(production.labels.map(_.toLowerCase(java.util.Locale.ROOT)).toSet == Set("positive", "negative"))

    def casingChanges(model: ReviewSentiment): (Int, Int) = {
      val rows = model.transform(input)
        .select("review_id", "variant", "sentiment_label", "sentiment_score", "sentiment_status").collect()
      require(rows.length == 18 && rows.forall(row => row.getString(4) == "scored" && !row.isNullAt(3)))
      val groups = rows.groupBy(_.getInt(0)).values
      val changedLabels = groups.count(group => group.map(_.getString(2)).distinct.length > 1)
      val changedScores = groups.count { group =>
        val scores = group.map(_.getDouble(3))
        scores.max - scores.min > 1e-5
      }
      (changedLabels, changedScores)
    }
    val changes = casingChanges(production)
    require(changes == (0, 0), s"Uncased predictions varied across capitalization: $changes")
    println("PASS 18 synthetic casing variants preserved scores, labels and IDs")
  }
}
