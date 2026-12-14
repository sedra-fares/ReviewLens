package reviewlens.analytics

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.HexFormat
import java.util.concurrent.TimeUnit
import org.mongodb.scala._
import org.mongodb.scala.model.{Projections, Sorts}
import scala.concurrent.{ExecutionContext, Future}

private[reviewlens] object FeedbackSnapshot {
  val DefaultOutput = "data/analytics/spark_sql_feedback_results"
  val Manifest = "_reviewlens_feedback_snapshot"

  def database(env: Map[String, String]): String = {
    val name = env.getOrElse("MONGODB_DATABASE", "reviewlens").trim
    require(name.nonEmpty, "MONGODB_DATABASE must not be blank")
    name
  }
  def collection(env: Map[String, String]): String = {
    val name = env.getOrElse("MONGODB_FEEDBACK_COLLECTION", "feedback").trim
    require(name.nonEmpty, "MONGODB_FEEDBACK_COLLECTION must not be blank")
    name
  }

  // Stream in MongoDB's indexed ID order and include fields that affect statistics or evidence.
  def fingerprint(client: MongoClient, env: Map[String, String], observe: org.mongodb.scala.bson.Document => Unit = _ => ())(implicit ec: ExecutionContext): Future[String] = {
    val source = client.getDatabase(database(env)).getCollection(collection(env))
      .withReadPreference(com.mongodb.ReadPreference.primary()).withReadConcern(com.mongodb.ReadConcern.MAJORITY)
    val digest = MessageDigest.getInstance("SHA-256")
    digest.update(s"${source.namespace.getFullName}\n".getBytes(UTF_8))
    source.find().sort(Sorts.ascending("_id")).projection(Projections.include("_id", "feedback_id",
      "parent_asin", "feature_normalized", "feedback_type", "sentiment", "opinion", "source_text", "event_timestamp"))
      .maxTime(180, TimeUnit.SECONDS).foldLeft(digest) { (hash, row) =>
        observe(row)
        val bytes = row.toJson().getBytes(UTF_8)
        hash.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
        hash.update(bytes)
        hash
      }.toFuture().map(hash => HexFormat.of().formatHex(hash.digest()))
  }
}
