package reviewlens.analytics

import com.mongodb.{ReadConcern, ReadPreference, WriteConcern}
import com.mongodb.client.MongoClients
import com.mongodb.client.gridfs.GridFSBuckets
import com.mongodb.client.gridfs.model.{GridFSFile, GridFSUploadOptions}
import com.mongodb.client.model.{Filters, Sorts}
import java.io.{ByteArrayInputStream, InputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.security.{DigestInputStream, MessageDigest}
import java.util.{HexFormat, UUID}
import org.bson.Document
import org.bson.types.ObjectId
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Immutable GridFS publication for reporting. Only a manifest makes uploaded parts visible to readers. */
private[reviewlens] object SparkSqlSnapshot {
  val Bucket = "spark_sql_snapshots"
  val Groups: Vector[String] = Vector("total_feedback", "overall_sentiment", "feature_sentiment_by_product",
    "general_sentiment_by_product", "feedback_type_counts")
  private val SnapshotId = "snapshot_id"
  private val Kind = "kind"
  private val Manifest = FeedbackSnapshot.Manifest

  final class Missing extends IllegalStateException("No complete Spark SQL GridFS snapshot is published.")
  final class Invalid(message: String) extends IllegalStateException(message)
  final case class Blob(id: ObjectId, filename: String, length: Long, metadata: Document)

  trait Store {
    def upload(filename: String, input: InputStream, metadata: Document): ObjectId
    def latestManifest(): Option[Blob]
    def files(snapshotId: String): Vector[Blob]
    def open(id: ObjectId): InputStream
  }

  def usingStore[A](env: Map[String, String])(run: Store => A): A =
    Using.resource(MongoClients.create(env("MONGODB_URI"))) { mongo =>
      val database = mongo.getDatabase(FeedbackSnapshot.database(env))
        .withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY)
        .withWriteConcern(WriteConcern.MAJORITY)
      val bucket = GridFSBuckets.create(database, Bucket)
      def blob(file: GridFSFile): Blob =
        Blob(file.getObjectId, file.getFilename, file.getLength, file.getMetadata)
      run(new Store {
        def upload(filename: String, input: InputStream, metadata: Document): ObjectId =
          bucket.uploadFromStream(filename, input, new GridFSUploadOptions().metadata(metadata))

        def latestManifest(): Option[Blob] =
          Option(bucket.find(Filters.eq("filename", Manifest))
            .sort(Sorts.descending("uploadDate", "_id")).first()).map(blob)

        def files(snapshotId: String): Vector[Blob] =
          Using.resource(bucket.find(Filters.eq(s"metadata.$SnapshotId", snapshotId)).iterator()) { cursor =>
            cursor.asScala.map(blob).toVector
          }

        def open(id: ObjectId): InputStream = bucket.openDownloadStream(id)
      })
    }

  private def isPart(name: String): Boolean = name.startsWith("part-") && name.endsWith(".csv")
  private def sha(): MessageDigest = MessageDigest.getInstance("SHA-256")
  private def hex(digest: MessageDigest): String = HexFormat.of().formatHex(digest.digest())
  private def validFingerprint(value: String): Boolean = value != null && value.matches("[0-9a-f]{64}")
  private def verify(condition: Boolean, reason: String): Unit =
    if (!condition) throw new Invalid(reason)

  def publish(store: Store, root: Path, fingerprint: String)(validateFeedback: => Unit): String = {
    require(validFingerprint(fingerprint), "Invalid feedback fingerprint")
    val snapshot = UUID.randomUUID().toString
    val files = Groups.flatMap { group =>
      val directory = root.resolve(group)
      require(Files.isRegularFile(directory.resolve("_SUCCESS")), s"Incomplete Spark SQL output: $group")
      val parts = Using.resource(Files.list(directory))(_.iterator().asScala
        .filter(path => Files.isRegularFile(path) && isPart(path.getFileName.toString)).toVector.sorted)
      require(parts.nonEmpty, s"Missing Spark SQL CSV parts: $group")
      parts.map(group -> _)
    }
    val inventory = files.map { case (group, path) =>
      val filename = path.getFileName.toString
      val length = Files.size(path)
      val digest = sha()
      val metadata = new Document(SnapshotId, snapshot).append(Kind, "part").append("group", group)
      val id = Using.resource(new DigestInputStream(Files.newInputStream(path), digest)) { input =>
        store.upload(filename, input, metadata)
      }
      new Document("id", id).append("group", group).append("filename", filename)
        .append("length", Long.box(length)).append("sha256", hex(digest))
    }
    validateFeedback
    val metadata = new Document(SnapshotId, snapshot).append(Kind, "manifest").append("parts", inventory.asJava)
    Using.resource(new ByteArrayInputStream(s"$fingerprint\n".getBytes(UTF_8))) { input =>
      store.upload(Manifest, input, metadata)
    }
    snapshot
  }

  def read(store: Store, expectedSnapshot: Option[String] = None)(consume: (String, InputStream) => Unit): String = {
    val manifest = store.latestManifest().getOrElse(throw new Missing)
    verify(manifest.metadata != null && manifest.metadata.getString(Kind) == "manifest",
      "Invalid Spark SQL GridFS manifest metadata")
    val snapshot = manifest.metadata.getString(SnapshotId)
    verify(snapshot != null && scala.util.Try(UUID.fromString(snapshot).toString == snapshot).getOrElse(false)
      && manifest.length == 65, "Invalid Spark SQL GridFS snapshot identity or manifest length")
    verify(expectedSnapshot.forall(_ == snapshot), "Latest Spark SQL GridFS snapshot does not match the expected run")
    val fingerprint = Using.resource(store.open(manifest.id)) { input =>
      val line = new String(input.readNBytes(66), UTF_8)
      verify(line.matches("[0-9a-f]{64}\n"), "Invalid Spark SQL GridFS manifest fingerprint")
      line.stripSuffix("\n")
    }
    val parts = Option(manifest.metadata.getList("parts", classOf[Document]))
      .getOrElse(throw new Invalid("Missing Spark SQL GridFS snapshot inventory")).asScala.toVector
    val ids = parts.map(_.getObjectId("id"))
    val paths = parts.map(part => part.getString("group") -> part.getString("filename"))
    verify(paths.map(_._1).toSet == Groups.toSet && paths.distinct.size == paths.size &&
      paths.forall { case (_, file) => file != null && isPart(file) } &&
      ids.forall(_ != null) && ids.distinct.size == ids.size, "Invalid Spark SQL GridFS snapshot inventory")
    val stored = store.files(snapshot)
    val byId = stored.map(file => file.id -> file).toMap
    verify(stored.size == ids.size + 1 && byId.keySet == ids.toSet + manifest.id,
      "Spark SQL GridFS snapshot is incomplete or inconsistent")
    parts.foreach { part =>
      val file = byId(part.getObjectId("id"))
      val group = part.getString("group")
      verify(file.filename == part.getString("filename") && Option(part.getLong("length")).exists(_.longValue == file.length) &&
        file.metadata != null && file.metadata.getString(Kind) == "part" &&
        file.metadata.getString(SnapshotId) == snapshot && file.metadata.getString("group") == group,
        "Mismatched Spark SQL GridFS part metadata")
      val digest = sha()
      Using.resource(new DigestInputStream(store.open(file.id), digest)) { input =>
        consume(group, input)
        val buffer = new Array[Byte](8192)
        while (input.read(buffer) != -1) ()
        verify(hex(digest) == part.getString("sha256"), "Mismatched Spark SQL GridFS part checksum")
      }
    }
    fingerprint
  }
}
