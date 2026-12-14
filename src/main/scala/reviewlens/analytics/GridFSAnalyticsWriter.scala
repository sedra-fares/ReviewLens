
package reviewlens.analytics

import com.mongodb.client.MongoClients
import com.mongodb.client.gridfs.GridFSBucket
import com.mongodb.client.gridfs.GridFSBuckets
import com.mongodb.client.gridfs.model.GridFSUploadOptions
import org.bson.Document
import org.bson.types.ObjectId

import java.io.File
import java.io.FileInputStream
import scala.collection.mutable.ArrayBuffer

object GridFSAnalyticsWriter {

  private val mongoUri = sys.env.getOrElse(
    "MONGODB_URI",
    throw new RuntimeException("MONGODB_URI is not configured")
  )

  private val databaseName = "reviewlens"

  private def getCsvFiles(directory: File): Seq[File] = {
    Option(directory.listFiles()).toSeq.flatten.flatMap { file =>
      if (file.isDirectory) {
        getCsvFiles(file)
      } else if (file.isFile && file.getName.endsWith(".csv")) {
        Seq(file)
      } else {
        Seq.empty
      }
    }
  }

  def uploadCsvDirectory(
                          localDirectory: String,
                          analyticsName: String
                        ): Unit = {

    val directory = new File(localDirectory)

    if (!directory.exists() || !directory.isDirectory) {
      throw new RuntimeException(
        s"Analytics directory not found: $localDirectory"
      )
    }

    val csvFiles = getCsvFiles(directory)

    if (csvFiles.isEmpty) {
      throw new RuntimeException(
        s"No CSV files found in: $localDirectory"
      )
    }

    val mongoClient = MongoClients.create(mongoUri)

    try {
      val database = mongoClient.getDatabase(databaseName)
      val bucket: GridFSBucket = GridFSBuckets.create(database)

      val uploadedIds = ArrayBuffer[ObjectId]()

      // Upload new files first. Keep previous results untouched.
      try {
        csvFiles.foreach { file =>

          val relativeFilePath = directory.toPath
            .relativize(file.toPath)
            .toString
            .replace(File.separator, "/")

          val metadata = new Document()
            .append("analytics_name", analyticsName)
            .append(
              "relative_path",
              s"$analyticsName/$relativeFilePath"
            )
            .append("content_type", "text/csv")

          val options = new GridFSUploadOptions()
            .metadata(metadata)

          val inputStream = new FileInputStream(file)

          try {
            val uploadedId = bucket.uploadFromStream(
              file.getName,
              inputStream,
              options
            )

            uploadedIds += uploadedId

            println(
              s"Uploaded ${file.getName} to MongoDB GridFS"
            )
          } finally {
            inputStream.close()
          }
        }

        println(
          s"All new files uploaded successfully. Total: ${uploadedIds.size}"
        )

      } catch {
        case error: Exception =>
          // Remove only the partially uploaded new files.
          uploadedIds.foreach { id =>
            try {
              bucket.delete(id)
            } catch {
              case cleanupError: Exception =>
                println(
                  s"Warning: Failed to clean up uploaded file $id: " +
                    cleanupError.getMessage
                )
            }
          }

          throw new RuntimeException(
            s"Upload failed for $analyticsName. Previous results were preserved.",
            error
          )
      }

      // Delete old files only after all new files were uploaded successfully.
      val oldFiles = bucket
        .find(new Document("metadata.analytics_name", analyticsName))
        .iterator()

      try {
        while (oldFiles.hasNext) {
          val oldFile = oldFiles.next()

          if (!uploadedIds.contains(oldFile.getObjectId)) {
            bucket.delete(oldFile.getObjectId)
          }
        }
      } finally {
        oldFiles.close()
      }

      println(
        s"Analytics '$analyticsName' replaced successfully. " +
          s"Total CSV files: ${csvFiles.size}"
      )

    } finally {
      mongoClient.close()
    }
  }
}
