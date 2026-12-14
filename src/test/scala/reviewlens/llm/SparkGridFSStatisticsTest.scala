package reviewlens.llm

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.file.{Files, Path}
import java.util.UUID
import org.bson.Document
import org.bson.types.ObjectId
import org.mongodb.scala.{MongoClient, Document => MongoDocument}
import reviewlens.analytics.{FeedbackSnapshot, SparkSqlSnapshot}
import reviewlens.analytics.SparkSqlSnapshot.{Blob, Store}
import reviewlens.llm.LlmModels._
import scala.collection.mutable
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

object SparkGridFSStatisticsTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private val fingerprint = "a" * 64
  private val otherFingerprint = "b" * 64
  private val membership = Map("A" -> Set("f1", "f2", "g1", "g2", "g3"))
  private val fixture = Map(
    "total_feedback" -> "total_feedback_count,reviews_with_feedback,distinct_users\n5,4,3\n",
    "overall_sentiment" -> "sentiment,feedback_count\npositive,2\nnegative,2\nneutral,1\n",
    "feature_sentiment_by_product" -> "parent_asin,feature_normalized,sentiment,feedback_count\nA,\"screen, large\",positive,2\n",
    "general_sentiment_by_product" -> "parent_asin,sentiment,feedback_count\nA,negative,2\nA,neutral,1\n",
    "feedback_type_counts" -> "feedback_type,feedback_count\nfeature,2\ngeneral,3\n"
  )

  private final class InMemoryGridFS extends Store {
    val blobs = mutable.LinkedHashMap.empty[ObjectId, (Blob, Array[Byte])]
    var refuse: Document => Boolean = _ => false

    def upload(filename: String, input: InputStream, metadata: Document): ObjectId = {
      require(!refuse(metadata), "Simulated GridFS upload failure")
      val bytes = input.readAllBytes()
      val id = new ObjectId()
      blobs(id) = Blob(id, filename, bytes.length.toLong, new Document(metadata)) -> bytes
      id
    }

    def latestManifest(): Option[Blob] =
      blobs.valuesIterator.map(_._1).filter(_.filename == FeedbackSnapshot.Manifest).toVector.lastOption
    def files(snapshotId: String): Vector[Blob] =
      blobs.valuesIterator.map(_._1).filter(_.metadata.getString("snapshot_id") == snapshotId).toVector
    def open(id: ObjectId): InputStream = new ByteArrayInputStream(blobs(id)._2)
  }

  private def await[A](future: Future[A]): A = Await.result(future, 20.seconds)

  def main(args: Array[String]): Unit = {
    if (args.isEmpty) withFixture(verify)
    else {
      require(args.length == 1 && args.head.matches("mongodb://127\\.0\\.0\\.1:[0-9]+"),
        "Use only a disposable loopback MongoDB instance")
      withFixture(root => verifyLocalMongo(root, args.head))
    }
  }

  private def removeTree(root: Path): Unit =
    Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.delete))

  private def withFixture(test: Path => Unit): Unit = {
    val root = Files.createTempDirectory("reviewlens-gridfs-fixture-")
    try {
      fixture.foreach { case (group, csv) =>
        val directory = Files.createDirectory(root.resolve(group))
        Files.writeString(directory.resolve("_SUCCESS"), "")
        Files.writeString(directory.resolve("part-00000.csv"), csv)
      }
      test(root)
    } finally if (Files.exists(root)) removeTree(root)
  }

  private def verifyLocalMongo(root: Path, uri: String): Unit = {
    val database = s"reviewlens_gridfs_test_${UUID.randomUUID().toString.replace("-", "")}"
    val env = Map("MONGODB_URI" -> uri, "MONGODB_DATABASE" -> database, "SPARKSQL_OUTPUT_PATH" -> root.toString)
    Using.resource(MongoClient(uri)) { client =>
      val feedback = client.getDatabase(database).getCollection("feedback")
      val documents = Vector(("f1", "feature", "positive"), ("f2", "feature", "positive"),
        ("g1", "general", "negative"), ("g2", "general", "negative"), ("g3", "general", "neutral"))
        .map { case (id, kind, sentiment) =>
          MongoDocument("feedback_id" -> id, "parent_asin" -> "A", "feedback_type" -> kind,
            "sentiment" -> sentiment, "feature_normalized" -> (if (kind == "feature") "screen, large" else ""),
            "opinion" -> "Synthetic feature opinion", "source_text" -> "Synthetic general feedback")
        }
      await(feedback.insertMany(documents).toFuture())
      val digest = await(FeedbackSnapshot.fingerprint(client, env))
      SparkSqlSnapshot.usingStore(env)(SparkSqlSnapshot.publish(_, root, digest) {
        assert(await(FeedbackSnapshot.fingerprint(client, env)) == digest)
      })
      removeTree(root)
      val result = await(SparkGridFSStatistics.fromEnvironment(client, env))("A")
      assert(result.feedbackIds == membership("A") && result.statistics.total == ReportStatistics(2, 2, 1))
      println("PASS real GridFS adapter and production statistics reader on disposable loopback MongoDB")
    }
  }

  private def verify(root: Path): Unit = {
    Files.writeString(root.resolve(FeedbackSnapshot.Manifest), s"$fingerprint\n")
    val old = await(SparkCsvStatistics.load(root, () => Future.successful(fingerprint), () => membership))
    val scans = new java.util.concurrent.atomic.AtomicInteger
    def load(store: Store, actual: String = fingerprint,
             liveIds: Map[String, Set[String]] = membership,
             expectedSnapshot: Option[String] = None): Future[Map[String, ProductSnapshot]] =
      SparkGridFSStatistics.load(() => SparkGridFSStatistics.read(store, expectedSnapshot), () => {
        scans.incrementAndGet()
        Future.successful(actual)
      }, () => liveIds)
    def rejected(future: Future[Map[String, ProductSnapshot]], reason: String): Unit =
      assert(Try(await(future)).failed.toOption.exists {
        case e: SparkGridFSStatistics.StartupFailure => e.getMessage.contains(reason)
        case _ => false
      })

    val store = new InMemoryGridFS
    rejected(load(store), "No complete")
    assert(scans.get() == 0, "Missing manifest should fail before scanning feedback")
    val snapshot = SparkSqlSnapshot.publish(store, root, fingerprint) {
      assert(store.latestManifest().isEmpty, "Manifest must be uploaded last")
      assert(store.blobs.size == SparkSqlSnapshot.Groups.size)
    }
    val first = store.latestManifest().get
    assert(first.metadata.getString("snapshot_id") == snapshot)
    assert(store.files(snapshot).size == 6)
    assert(await(load(store)) == old && scans.get() == 1, "GridFS and historical CSV statistics must match")
    rejected(load(store, otherFingerprint), "stale")
    rejected(load(store, liveIds = Map.empty), "membership differ")

    store.refuse = _.getString("group") == "feedback_type_counts"
    assert(Try(SparkSqlSnapshot.publish(store, root, otherFingerprint)(())).isFailure)
    assert(store.latestManifest().contains(first) && await(load(store)) == old)
    store.refuse = _.getString("kind") == "manifest"
    assert(Try(SparkSqlSnapshot.publish(store, root, otherFingerprint)(())).isFailure)
    assert(store.latestManifest().contains(first) && await(load(store)) == old)
    store.refuse = _ => false
    assert(Try(SparkSqlSnapshot.publish(store, root, otherFingerprint) {
      throw new IllegalStateException("Feedback changed")
    }).isFailure)
    assert(store.latestManifest().contains(first) && await(load(store)) == old)

    val next = SparkSqlSnapshot.publish(store, root, fingerprint)(())
    assert(next != snapshot && store.files(snapshot).size == 6)
    val beforeMismatch = scans.get()
    rejected(load(store, expectedSnapshot = Some(snapshot)), "does not match the expected run")
    assert(scans.get() == beforeMismatch, "A different publication should fail before scanning feedback")
    assert(await(load(store, expectedSnapshot = Some(next))) == old)
    removeTree(root)
    assert(!Files.exists(root) && await(load(store)) == old, "Reporting must work without any local CSV files")

    val parts = store.files(next).filter(_.metadata.getString("kind") == "part")
    val damaged = parts.find(_.metadata.getString("group") == "total_feedback").get
    val original = store.blobs.remove(damaged.id).get
    rejected(load(store), "incomplete")
    store.blobs(damaged.id) = original._1 -> original._2.map(b => if (b == '5'.toByte) '6'.toByte else b)
    rejected(load(store), "checksum")
    store.blobs(damaged.id) = original
    val foreign = new Document(damaged.metadata).append("group", "overall_sentiment")
    store.blobs(damaged.id) = damaged.copy(metadata = foreign) -> original._2
    rejected(load(store), "metadata")
    store.blobs(damaged.id) = original
    assert(await(load(store)) == old)
    println("PASS GridFS publication, completeness, checksum, fingerprint, CSV parity and load without local files")
  }
}
