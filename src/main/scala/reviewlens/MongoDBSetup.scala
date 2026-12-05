package reviewlens

import org.mongodb.scala._
import org.mongodb.scala.bson.Document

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
    database.getCollection("reviews")

  def main(args: Array[String]): Unit = {

    try {
      val collections = Await.result(
        database.listCollectionNames().toFuture(),
        10.seconds
      )

      println("Successfully connected to MongoDB Atlas!")
      println("Database: reviewlens")
      println("Collections:")
      collections.foreach(println)

      // Test review
      val testReview = Document(
        "review_id" -> "scala_mongodb_test_001",
        "text" -> "This product is excellent!",
        "rating" -> 5,
        "source" -> "setup_test",
        "is_test" -> true
      )

      // Avoid duplicate test records
      Await.result(
        reviewsCollection
          .deleteOne(Document("review_id" -> "scala_mongodb_test_001"))
          .toFuture(),
        10.seconds
      )

      // Insert review
      val insertResult = Await.result(
        reviewsCollection.insertOne(testReview).toFuture(),
        10.seconds
      )

      println("Test review inserted successfully!")
      println(s"Inserted ID: ${insertResult.getInsertedId}")

    } catch {
      case e: Exception =>
        println(s"MongoDB operation failed: ${e.getMessage}")

    } finally {
      mongoClient.close()
    }
  }
}