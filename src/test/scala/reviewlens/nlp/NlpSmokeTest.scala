package reviewlens.nlp

import ai.onnxruntime.{OrtEnvironment, OrtProvider}
import com.johnsnowlabs.nlp.DocumentAssembler
import com.johnsnowlabs.nlp.annotators.Tokenizer
import org.apache.spark.ml.Pipeline
import org.apache.spark.sql.SparkSession
import org.jsoup.Jsoup

object NlpSmokeTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ReviewLens NLP smoke test")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .getOrCreate()

    try {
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
    } finally {
      spark.stop()
    }
  }
}
