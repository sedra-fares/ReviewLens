package reviewlens.analytics

import com.mongodb.client.MongoClients
import com.mongodb.client.gridfs.GridFSBucket
import com.mongodb.client.gridfs.GridFSBuckets
import com.mongodb.client.gridfs.model.GridFSUploadOptions
import org.bson.Document

import java.io.File
import java.io.FileInputStream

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

    val mongoClient = MongoClients.create(mongoUri)

    try {
      val database = mongoClient.getDatabase(databaseName)

      // Use the default GridFS bucket: fs.files and fs.chunks
      val bucket: GridFSBucket =
        GridFSBuckets.create(database)

      // Delete previous files belonging to this analytics output
      val oldFiles = bucket
        .find(new Document("metadata.analytics_name", analyticsName))
        .iterator()

      try {
        while (oldFiles.hasNext) {
          val oldFile = oldFiles.next()
          bucket.delete(oldFile.getObjectId)
        }
      } finally {
        oldFiles.close()
      }

      // Include CSV files inside nested directories
      val csvFiles = getCsvFiles(directory)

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
          bucket.uploadFromStream(
            file.getName,
            inputStream,
            options
          )

          println(
            s"Uploaded ${file.getName} to MongoDB GridFS"
          )
        } finally {
          inputStream.close()
        }
      }

      println(
        s"Analytics '$analyticsName' uploaded successfully. " +
          s"Total CSV files: ${csvFiles.size}"
      )

    } finally {
      mongoClient.close()
    }
  }
}