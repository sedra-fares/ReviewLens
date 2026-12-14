package reviewlens

import org.mongodb.scala._
import org.mongodb.scala.bson.Document
import org.mongodb.scala.model.{IndexOptions, Indexes, ReplaceOptions}

import scala.concurrent.Await
import scala.concurrent.duration._

object MongoDBSetup {

  private val mongoUri = sys.env.getOrElse(
    "MONGODB_URI",
    throw new RuntimeException("MONGODB_URI is not configured")
  )

  val mongoClient: MongoClient = MongoClient(mongoUri)

  val database: MongoDatabase =
    mongoClient.getDatabase("reviewlens")

  val reviewsCollection: MongoCollection[Document] =
    database.getCollection("feedback")

  def main(args: Array[String]): Unit = {

    try {
      val collections = Await.result(
        database.listCollectionNames().toFuture(),
        60.seconds
      )

      println("Successfully connected to MongoDB Atlas!")
      println("Database: reviewlens")
      println("Collections:")
      collections.foreach(println)

      // Create a unique index on review_id
      Await.result(
        reviewsCollection
          .createIndex(
            Indexes.ascending("review_id"),
            IndexOptions().unique(true)
          )
          .toFuture(),
        10.seconds
      )

      println("Unique index on review_id created successfully!")

      // Test review
      val testReview = Document(
        "review_id" -> "scala_mongodb_test_001",
        "text" -> "This product is excellent!",
        "rating" -> 5,
        "source" -> "setup_test",
        "is_test" -> true
      )

      // Upsert test review to avoid duplicates
      val upsertResult = Await.result(
        reviewsCollection
          .replaceOne(
            Document("review_id" -> "scala_mongodb_test_001"),
            testReview,
            ReplaceOptions().upsert(true)
          )
          .toFuture(),
        10.seconds
      )

      println("Test review upserted successfully!")
      println(s"Matched count: ${upsertResult.getMatchedCount}")
      println(s"Upserted ID: ${upsertResult.getUpsertedId}")

    } catch {
      case e: Exception =>
        println(s"MongoDB operation failed: ${e.getMessage}")

    } finally {
      mongoClient.close()
    }
  }
}