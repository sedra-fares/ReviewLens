package reviewlens.llm

import java.util.concurrent.TimeUnit
import org.mongodb.scala.MongoClient
import org.mongodb.scala.model.{Filters, Projections}
import reviewlens.llm.LlmModels._
import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import scala.util.Using
import scala.util.control.NonFatal

/** Opt-in Atlas read check. Prints counts only and does not call the LLM. */
object FeedbackRepositoryAtlasTest {
  def main(args: Array[String]): Unit = {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val env = sys.env
    val uri = env.getOrElse("MONGODB_URI", throw new IllegalArgumentException("MONGODB_URI is required"))
    try Using.resource(MongoClient(uri)) { client =>
      val collection = client.getDatabase("reviewlens")
        .getCollection(env.getOrElse("MONGODB_FEEDBACK_COLLECTION", "feedback"))
      val repository = FeedbackRepository.fromEnvironment(client, env.updated("LLM_MAX_EVIDENCE_RECORDS", "6"))
      val counts = Vector("feature", "general").map { kind =>
        val filter = if (kind == "feature")
          Filters.and(Filters.equal("feedback_type", kind), Filters.regex("feature_normalized", "\\S"))
        else Filters.equal("feedback_type", kind)
        val found = Await.result(collection.find(filter)
          .projection(Projections.include("parent_asin", "feature_normalized"))
          .limit(1).maxTime(10, TimeUnit.SECONDS).toFuture(), 40.seconds).headOption
        val count = found.map { row =>
          val product = row.getString("parent_asin")
          val scope = if (kind == "feature") FeatureScope(product, row.getString("feature_normalized"))
                      else GeneralScope(product)
          val evidence = Await.result(repository.fetch(scope), 40.seconds)
          require(evidence.nonEmpty && evidence.size <= 6)
          require(evidence.map(_.feedbackId).distinct.size == evidence.size)
          require(evidence.forall { item =>
            item.text.value.codePointCount(0, item.text.value.length) <= 320 &&
              (if (kind == "feature") item.text.isInstanceOf[Opinion] else item.text.isInstanceOf[SourceExcerpt])
          })
          evidence.size
        }
        s"$kind=${count.fold("no matching scope")(_.toString)}"
      }
      require(counts.exists(!_.endsWith("no matching scope")), "No scoped evidence in the configured collection")
      println(s"PASS Atlas read-only feedback checks: ${counts.mkString(", ")}")
    } catch {
      case NonFatal(error) => throw new IllegalStateException(s"Atlas feedback check failed (${error.getClass.getSimpleName})")
    }
  }
}
