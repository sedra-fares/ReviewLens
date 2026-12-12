package reviewlens.llm

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import com.mongodb.event.{CommandListener, CommandStartedEvent}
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

  def main(args: Array[String]): Unit = {
    val scans = new AtomicInteger
    val settings = MongoClientSettings.builder().applyConnectionString(new ConnectionString(sys.env("MONGODB_URI")))
      .addCommandListener(new CommandListener {
        override def commandStarted(event: CommandStartedEvent): Unit = {
          val projection = event.getCommand.getDocument("projection", new org.bson.BsonDocument)
          if (event.getCommandName == "find" && projection.containsKey("source_text") &&
              projection.containsKey("event_timestamp")) scans.incrementAndGet()
        }
      }).build()
    Using.resource(MongoClient(settings))(verify(_, args, scans))
  }

  private def verify(client: MongoClient, args: Array[String], scans: AtomicInteger): Unit = {
    val collection = client.getDatabase("reviewlens")
      .getCollection(sys.env.getOrElse("MONGODB_FEEDBACK_COLLECTION", "feedback"))
    val started = System.nanoTime()
    val provider = await(SparkCsvStatistics.fromEnvironment(client, sys.env))
    println(f"Atlas Spark CSV startup verification took ${(System.nanoTime() - started) / 1e9}%.3f s")
    assert(scans.get() == 1)
    val product = args.headOption.getOrElse("B091JB6HQ7")
    val feature = args.lift(1).getOrElse("speakers")
    for (scope <- Vector(FeatureScope(product, feature), GeneralScope(product))) {
      val filter = FeedbackRepository.scopeFilter(scope)
      val probe = await(collection.find(Filters.and(filter, Filters.regex("feedback_id", "\\S")))
        .projection(org.mongodb.scala.model.Projections.include("feedback_id")).first().head())
      val expected = Vector("positive", "negative", "neutral").map(label => await(collection.countDocuments(
        Filters.and(filter, Filters.regex("feedback_id", "\\S"), Filters.equal("sentiment", label))).toFuture()))
      val actual = await(provider.verified(scope, Instant.now(), Set(probe.getString("feedback_id"))))
      val expectedCounts = ReportStatistics(expected(0), expected(1), expected(2))
      assert(actual.contains(expectedCounts))
      assert(await(provider.verified(scope, Instant.now(), Set(probe.getString("feedback_id")))).contains(expectedCounts))
      assert(await(provider.verified(scope, Instant.now(), Set("missing-statistics-test-id"))).isEmpty)
      println(s"PASS Atlas Spark CSV reconciliation $scope counts=${expected.mkString(",")}")
    }
    assert(scans.get() == 1)
    println(s"Atlas fingerprint find commands=${scans.get()} across startup and six candidate checks")
  }
}
