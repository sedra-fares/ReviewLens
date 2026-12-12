package reviewlens.llm

import java.time.Instant
import org.mongodb.scala._
import org.mongodb.scala.model.Filters
import reviewlens.llm.LlmModels._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.Using

/** Run against a completed Spark export of the stable demo feedback dataset. */
object SparkCsvStatisticsAtlasTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private def await[A](work: Future[A]): A = Await.result(work, 90.seconds)

  def main(args: Array[String]): Unit = Using.resource(MongoClient(sys.env("MONGODB_URI"))) { client =>
    val collection = client.getDatabase("reviewlens")
      .getCollection(sys.env.getOrElse("MONGODB_FEEDBACK_COLLECTION", "feedback"))
    val provider = SparkCsvStatistics.fromEnvironment(client, sys.env)
    val product = args.headOption.getOrElse("B091JB6HQ7")
    val feature = args.lift(1).getOrElse("speakers")
    for (scope <- Vector(FeatureScope(product, feature), GeneralScope(product))) {
      val filter = FeedbackRepository.scopeFilter(scope)
      val probe = await(collection.find(Filters.and(filter, Filters.regex("feedback_id", "\\S")))
        .projection(org.mongodb.scala.model.Projections.include("feedback_id")).first().head())
      val expected = Vector("positive", "negative", "neutral").map(label => await(collection.countDocuments(
        Filters.and(filter, Filters.regex("feedback_id", "\\S"), Filters.equal("sentiment", label))).toFuture()))
      val actual = await(provider.verified(scope, Instant.now(), Set(probe.getString("feedback_id"))))
      assert(actual.contains(ReportStatistics(expected(0), expected(1), expected(2))))
      println(s"PASS Atlas Spark CSV reconciliation $scope counts=${expected.mkString(",")}")
    }
  }
}
