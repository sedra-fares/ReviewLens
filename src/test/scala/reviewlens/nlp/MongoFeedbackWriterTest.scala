package reviewlens.nlp

import java.sql.Timestamp
import java.util.UUID

import org.apache.spark.sql.SparkSession
import org.mongodb.scala.MongoClient
import org.mongodb.scala.bson.Document
import reviewlens.nlp.FeedbackPipeline._
import reviewlens.nlp.aos.T5Projection
import reviewlens.storage.MongoFeedbackWriter

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Using

/** Opt-in Atlas regression using fresh collections and synthetic inference outcomes. */
object MongoFeedbackWriterTest {
  def main(args: Array[String]): Unit = {
    val uri = sys.env("MONGODB_URI")
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val reviewsName = s"reviews_nlp_test_guard_$suffix"
    val feedbackName = s"feedback_nlp_test_guard_$suffix"
    val spark = SparkSession.builder().appName("ReviewLens MongoDB cleanup regression")
      .master("local[2]").config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try {
      Using.resource(new MongoFeedbackWriter(spark, uri, "reviewlens", reviewsName, feedbackName)) { writer =>
        Using.resource(MongoClient(uri)) { client =>
          val feedback = client.getDatabase("reviewlens").getCollection(feedbackName)
          val text = "The battery is excellent."

          def input(id: String): Prepared =
            Prepared(Original(id, "child", "parent", "user", 5, "Title", text, 1000L,
              new Timestamp(1000L), None, true, "test-brand", "smartphone"), text)

          def stored(id: String): Set[Document] =
            Await.result(feedback.find(Document("review_id" -> id)).toFuture(), 60.seconds).toSet

          val t5Failure = input("t5-failure")
          val fallbackFailure = input("fallback-failure")
          val success = input("successful-reprocessing")
          val inputs = Vector(t5Failure, fallbackFailure, success)
          val initial = inputs.map { prepared =>
            val projection = T5Projection.project(prepared.review.review_id, "parent", text, "battery:excellent:positive")
            resolve(prepared, Evidence("feature_scored", false, projection, "", text),
              None, attempted = false, defaultAliases)
          }

          writer.initialize()
          writer.write(initial)
          val prior = inputs.map(prepared => stored(prepared.review.review_id))
          assert(prior.forall(_.size == 1))

          val failedT5 = Evidence("inference_failure", false, EmptyProjection, "")
          val noTriplets = Evidence("no_triplets", false, EmptyProjection, "")
          val fallbackScored = resolve(t5Failure, failedT5, Some("positive"), attempted = true, defaultAliases)
          val failedFallback = resolve(fallbackFailure, noTriplets, None, attempted = true, defaultAliases)
          val noFeedback = resolve(success, Evidence("empty_text", false, EmptyProjection, ""),
            None, attempted = false, defaultAliases)

          writer.write(Vector(fallbackScored, failedFallback, noFeedback))

          val afterT5Failure = stored(t5Failure.review.review_id)
          assert(prior(0).subsetOf(afterT5Failure) && afterT5Failure.size == 2)
          assert(stored(fallbackFailure.review.review_id) == prior(1))
          assert(stored(success.review.review_id).isEmpty)
          println(s"PASS MongoDB cleanup guard: preserved feedback on either model failure and removed stale feedback on success ($reviewsName, $feedbackName)")
        }
      }
    } finally spark.stop()
  }
}
