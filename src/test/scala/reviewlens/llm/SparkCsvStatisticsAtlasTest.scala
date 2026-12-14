package reviewlens.llm

import java.util.concurrent.atomic.AtomicInteger
import com.mongodb.event.{CommandListener, CommandStartedEvent}
import org.mongodb.scala._
import org.mongodb.scala.model.Filters
import reviewlens.analytics.FeedbackSnapshot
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
    val collection = client.getDatabase(FeedbackSnapshot.database(sys.env))
      .getCollection(FeedbackSnapshot.collection(sys.env))
    val started = System.nanoTime()
    val provider = await(SparkGridFSStatistics.fromEnvironment(client, sys.env))
    println(f"Atlas Spark SQL GridFS startup verification took ${(System.nanoTime() - started) / 1e9}%.3f s")
    assert(scans.get() == 1)
    val product = args.headOption.getOrElse("B091JB6HQ7")
    val feature = args.lift(1).getOrElse("speakers")
    val snapshot = provider(product)
    for (scope <- Vector(FeatureScope(product, feature), GeneralScope(product), ProductScope(product))) {
      val filter = FeedbackRepository.scopeFilter(scope)
      val expected = Vector("positive", "negative", "neutral").map(label => await(collection.countDocuments(
        Filters.and(filter, Filters.regex("feedback_id", "\\S"), Filters.equal("sentiment", label))).toFuture()))
      val actual = scope match {
        case _: ProductScope => snapshot.statistics.total
        case _: GeneralScope => snapshot.statistics.general
        case FeatureScope(_, name) => snapshot.statistics.features.toMap.apply(name)
      }
      assert(actual == ReportStatistics(expected(0), expected(1), expected(2)))
      println(s"PASS Atlas Spark SQL GridFS reconciliation $scope counts=${expected.mkString(",")}")
    }
    assert(snapshot.feedbackIds.size == snapshot.statistics.total.total)
    val repository = FeedbackRepository.fromEnvironment(client)
    val sample = await(repository.productSample(ProductScope(product), snapshot, snapshot.feedbackIds, 6))
    assert(sample.nonEmpty && sample.size <= 6 && sample.map(_.feedbackId).distinct.size == sample.size)
    assert(sample.forall(row => snapshot.feedbackIds(row.feedbackId) &&
      row.text.codePointCount(0, row.text.length) <= 320))
    assert(sample.exists(_.feature.isDefined) && sample.exists(_.feature.isEmpty))
    println(s"PASS read-only product sample: ${sample.size} records")
    assert(scans.get() == 1)
    println(s"Atlas fingerprint find commands=${scans.get()} during startup")
  }
}
