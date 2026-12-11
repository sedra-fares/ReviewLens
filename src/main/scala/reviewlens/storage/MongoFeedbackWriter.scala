
package reviewlens.storage

import org.mongodb.scala._
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{
  DeleteManyModel,
  IndexOptions,
  Indexes,
  ReplaceOneModel,
  ReplaceOptions,
  UpdateOneModel,
  UpdateOptions
}

import org.apache.spark.sql.SparkSession
import reviewlens.nlp.FeedbackPipeline

import scala.concurrent.Await
import scala.concurrent.duration._

final class MongoFeedbackWriter(
    spark: SparkSession,
    uri: String,
    databaseName: String = "reviewlens",
    reviewsName: String = "reviews",
    feedbackName: String = "feedback"
) extends AutoCloseable {

  require(
    reviewsName != feedbackName,
    "Reviews and feedback must use separate collections"
  )

  private val client = MongoClient(uri)
  private val database = client.getDatabase(databaseName)

  private val reviews =
    database.getCollection(reviewsName)

  private val feedback =
    database.getCollection(feedbackName)

  private val timeout = 60.seconds

  def initialize(): Unit = {

    Await.result(
      reviews.createIndex(
        Indexes.ascending("review_id"),
        IndexOptions().unique(true)
      ).toFuture(),
      timeout
    )

    Await.result(
      feedback.createIndex(
        Indexes.ascending("feedback_id"),
        IndexOptions().unique(true)
      ).toFuture(),
      timeout
    )

    Await.result(
      feedback.createIndex(
        Indexes.ascending("review_id")
      ).toFuture(),
      timeout
    )

    Await.result(
      feedback.createIndex(
        Indexes.ascending(
          "parent_asin",
          "feature_normalized"
        )
      ).toFuture(),
      timeout
    )

    println("MongoDB NLP indexes initialized.")
  }

  private def upsert(
      collection: MongoCollection[Document],
      key: String,
      documents: Seq[Document]
  ): Unit = {

    documents.grouped(500).foreach { group =>

      val operations = group.map { document =>

        new ReplaceOneModel[Document](
          Document(key -> document.get(key)),
          document,
          ReplaceOptions().upsert(true)
        )
      }

      Await.result(
        collection.bulkWrite(operations).toFuture(),
        timeout
      )
    }
  }

  private def upsertReviews(documents: Seq[Document]): Unit = {

    documents.grouped(500).foreach { group =>
      val operations = group.map { document =>
        new UpdateOneModel[Document](
          Document("review_id" -> document.get("review_id")),
          Document("$set" -> document),
          UpdateOptions().upsert(true)
        )
      }

      Await.result(reviews.bulkWrite(operations).toFuture(), timeout)
    }
  }

  private def removeStaleFeedback(records: Vector[FeedbackPipeline.Enriched]): Unit = {

    val eligible = records.filterNot { record =>
      record.t5_status == "inference_failure" ||
        record.fallback_status == "inference_failure"
    }

    eligible.grouped(500).foreach { group =>
      val operations = group.map { record =>
        val reviewId = record.review.review_id
        val currentIds = record.feedback.map(_.feedback_id).distinct

        val filter =
          if (currentIds.isEmpty) {
            Document("review_id" -> reviewId)
          } else {
            Document(
              "review_id" -> reviewId,
              "feedback_id" -> Document("$nin" -> currentIds)
            )
          }

        new DeleteManyModel[Document](filter)
      }

      Await.result(feedback.bulkWrite(operations).toFuture(), timeout)
    }
  }

  def write(
      records: Vector[FeedbackPipeline.Enriched]
  ): Unit = {

    import spark.implicits._

    if (records.nonEmpty) {

      val enriched = spark.createDataset(records)

      val reviewDocuments = enriched
        .selectExpr(
          "review.*",
          "nlp_text",
          "extraction_status",
          "t5_status",
          "fallback_status",
          "fallback_reason",
          "input_truncated"
        )
        .select(
          org.apache.spark.sql.functions.to_json(
            org.apache.spark.sql.functions.struct(
              org.apache.spark.sql.functions.col("*")
            ),
            Map("ignoreNullFields" -> "false")
          ).as("json")
        )
        .as[String]
        .collect()
        .toVector
        .map(value => Document(value))

      val feedbackRecords =
        records.flatMap(_.feedback)

      val feedbackDocuments =
        if (feedbackRecords.isEmpty) {
          Vector.empty[Document]
        } else {
          spark.createDataset(feedbackRecords)
            .select(
              org.apache.spark.sql.functions.to_json(
                org.apache.spark.sql.functions.struct(
                  org.apache.spark.sql.functions.col("*")
                ),
                Map("ignoreNullFields" -> "false")
              ).as("json")
            )
            .as[String]
            .collect()
            .toVector
            .map(value => Document(value))
        }

      // Store all current feedback records.
      upsert(feedback, "feedback_id", feedbackDocuments)

      // Remove obsolete feedback for successfully processed reviews.
      removeStaleFeedback(records)

      // Update original reviews and NLP processing statuses.
      upsertReviews(reviewDocuments)

      println(
        s"MongoDB: ${reviewDocuments.size} reviews, " +
        s"${feedbackDocuments.size} feedback records upserted."
      )
    }
  }

  override def close(): Unit =
    client.close()
}
