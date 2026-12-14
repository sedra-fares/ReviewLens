package reviewlens.llm

import org.mongodb.scala.MongoClient
import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import scala.util.Using
import scala.util.control.NonFatal

object VerifySparkSqlSnapshot {
  def main(args: Array[String]): Unit = {
    require(args.isEmpty, "Usage: VerifySparkSqlSnapshot (set SPARKSQL_EXPECTED_SNAPSHOT_ID)")
    val env = sys.env
    val snapshot = env.getOrElse("SPARKSQL_EXPECTED_SNAPSHOT_ID", "")
    require(snapshot.matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"), "Expected a Spark SQL snapshot UUID")
    implicit val ec: ExecutionContext = ExecutionContext.global
    try Using.resource(MongoClient(env("MONGODB_URI"))) { mongo =>
      Await.result(SparkGridFSStatistics.fromEnvironment(mongo, env), 90.seconds)
      println(s"Verified Spark SQL GridFS snapshot: $snapshot")
    } catch {
      case error: SparkGridFSStatistics.StartupFailure => throw error
      case NonFatal(error) =>
        throw new IllegalStateException(s"Spark SQL GridFS verification failed (${error.getClass.getSimpleName})")
    }
  }
}
