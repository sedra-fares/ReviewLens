package reviewlens.nlp.sentiment

import java.util.Locale

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import reviewlens.nlp.TextPreprocessor

/** Checks case invariance in the finalized model and replays saved cohort comparisons.
  * Ratings in this regression serve only as a sentiment proxy.
  */
object SentimentCaseTest {
  def main(args: Array[String]): Unit = {
    require(args.length == 1, "Pass the extracted Amazon checkpoint directory")
    val spark = SparkSession.builder().appName("ReviewLens sentiment casing check").master("local[2]")
      .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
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
          (index, variant, content, "eng")
        }
      }.toDF("review_id", "variant", "text", "language_code")
      val input = TextPreprocessor.transform(fixture)
      val legacy = ReviewSentiment.loadForEvaluation(input, ReviewSentiment.Amazon, args.headOption,
        Set("positive", "negative"))
      val production = ReviewSentiment.load(input, args.headOption)
      require(legacy.caseSensitive && !production.caseSensitive)
      require(production.labels.toSet == Set("positive", "negative"))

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
      val oldChanges = casingChanges(legacy)
      val newChanges = casingChanges(production)
      require(newChanges == (0, 0), s"Uncased predictions varied across capitalization: $newChanges")
      println(s"PASS casing fixtures (6 sets, 3 variants each): archived=$oldChanges finalized=$newChanges (label, score changes)")

      val archived = spark.read.option("header", true).option("multiLine", true).option("escape", "\"")
        .csv("artifacts/nlp_evaluation/sentiment_predictions.csv")
        .select(col("review_id"), col("nlp_text"), col("language_code"), col("weak_rating_label"),
          col("sentiment_label").as("previous_label"), col("sentiment_status").as("previous_status"))
      val original = spark.read.option("mode", "FAILFAST").json("data/processed/electronics_cleaned.jsonl")
      val joined = original.join(broadcast(archived), "review_id").repartition(2)
      val result = production.transform(joined).localCheckpoint(eager = true)
      require(result.count() == 300)
      val originalColumns = original.columns.toIndexedSeq.map(col)
      require(result.select(originalColumns: _*).exceptAll(joined.select(originalColumns: _*)).isEmpty)
      require(result.filter(!col("sentiment_status").eqNullSafe(col("previous_status"))).isEmpty)
      require(result.filter(col("sentiment_status") === "scored" &&
        (!col("sentiment_label").isin("positive", "negative") || col("sentiment_score").isNull)).isEmpty)
      val scored = result.filter(col("sentiment_status") === "scored")
      val changed = scored.filter(col("sentiment_label") =!= col("previous_label")).count()
      val weak = scored.filter(col("weak_rating_label").isNotNull)
      val oldAgree = weak.filter(col("previous_label") === col("weak_rating_label")).count()
      val newAgree = weak.filter(col("sentiment_label") === col("weak_rating_label")).count()
      println(s"PASS archived balanced cohort: ${scored.count()}/300 scored; $changed labels changed; " +
        s"rating-proxy agreement archived=$oldAgree finalized=$newAgree denominator=${weak.count()}; original fields and statuses preserved")
    } finally spark.stop()
  }
}
