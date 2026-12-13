package reviewlens.llm

import java.util.concurrent.TimeUnit
import org.mongodb.scala.{MongoClient, MongoCollection}
import org.bson.conversions.Bson
import org.mongodb.scala.bson.{BsonString, Document}
import org.mongodb.scala.model.{Filters, Sorts}
import reviewlens.llm.LlmModels._
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

/** Read-only access to the NLP feedback collection. */
final class FeedbackRepository private[llm] (collection: MongoCollection[Document],
                                              private[llm] val maxEvidence: Int)(implicit ec: ExecutionContext) {
  import FeedbackRepository._

  /** Interleave small indexed lanes so a high-volume feature cannot fill the whole sample. */
  private[llm] def productSample(scope: ProductScope, snapshot: ProductSnapshot,
                                 candidateIds: Set[String], sampleSize: Int = 100): Future[Vector[FeedbackEvidence]] = {
    require(sampleSize >= 1 && sampleSize <= 100, "Invalid product sample size")
    if (candidateIds.isEmpty) return Future.successful(Vector.empty)
    val ids = candidateIds.toVector.sorted
    val features = snapshot.statistics
    val general = scopeFilter(GeneralScope(scope.parentAsin))
    val top = features.frequent.take(2).map { case (name, _) => scopeFilter(FeatureScope(scope.parentAsin, name)) }
    val negative = features.negative.take(2).map { case (name, _) =>
      Filters.and(scopeFilter(FeatureScope(scope.parentAsin, name)), Filters.equal("sentiment", "negative"))
    }
    val base = Filters.and(scopeFilter(scope), Filters.in("feedback_id", ids: _*))
    val lanes = Vector(Filters.equal("sentiment", "positive"), Filters.equal("sentiment", "negative"), general) ++
      negative ++ top ++ Vector(Filters.equal("sentiment", "neutral"), scopeFilter(scope))
    val projection = org.bson.BsonDocument.parse("""{"_id":0,"feedback_id":1,"feedback_type":1,"feature_normalized":1,
      "sentiment":1,"excerpt":{"$substrCP":[{"$ifNull":[{"$cond":[{"$eq":["$feedback_type","general"]},"$source_text","$opinion"]},""]},0,4096]}}""")
    def readLane(lane: Bson, offset: Int, usable: Vector[FeedbackEvidence]): Future[Vector[FeedbackEvidence]] = {
      collection.find(Filters.and(base, lane)).projection(projection).sort(evidenceSort)
        .skip(offset).limit(sampleSize).maxTime(10, TimeUnit.SECONDS).toFuture().flatMap { rows =>
          val prepared = rows.flatMap(prepare)
          val collected = (usable ++ prepared).take(sampleSize)
          // The verified snapshot is stable. Page only when redaction left this lane short.
          if (collected.size == sampleSize || rows.size < sampleSize) Future.successful(collected)
          else readLane(lane, offset + rows.size, collected)
        }
    }
    Future.sequence(lanes.map(readLane(_, 0, Vector.empty))).map { batches =>
      (0 until sampleSize).iterator.flatMap(index => batches.iterator.flatMap(_.lift(index)))
        .distinctBy(_.feedbackId).take(sampleSize).toVector
    }
  }

}

object FeedbackRepository {
  val DefaultMaxEvidence = 10
  private[llm] val MaxEvidence = 10
  private val allSentiments = Vector(Positive, Negative, Neutral)

  /** The caller owns the client and should create it with the existing MONGODB_URI. */
  def fromEnvironment(client: MongoClient, env: Map[String, String] = sys.env)
                     (implicit ec: ExecutionContext): FeedbackRepository = {
    val limit = env.get("LLM_MAX_EVIDENCE_RECORDS").fold(DefaultMaxEvidence) { value =>
      value.trim.toIntOption.filter(n => n >= 1 && n <= MaxEvidence).getOrElse(
        throw new IllegalArgumentException(s"LLM_MAX_EVIDENCE_RECORDS must be between 1 and $MaxEvidence"))
    }
    val name = reviewlens.analytics.FeedbackSnapshot.collection(env)
    new FeedbackRepository(client.getDatabase(reviewlens.analytics.FeedbackSnapshot.database(env)).getCollection(name), limit)
  }

  // Event time orders evidence. It does not determine which IDs are unprocessed.
  private[llm] val evidenceSort = Sorts.orderBy(Sorts.descending("event_timestamp"), Sorts.ascending("feedback_id"))

  private[llm] def scopeFilter(scope: ReportScope): Bson = scope match {
    case FeatureScope(parent, feature) =>
      Filters.and(Filters.equal("parent_asin", parent), Filters.equal("feature_normalized", feature),
        Filters.equal("feedback_type", "feature"))
    case ProductScope(parent) =>
      Filters.and(Filters.equal("parent_asin", parent), Filters.or(Filters.equal("feedback_type", "general"),
        Filters.and(Filters.equal("feedback_type", "feature"), Filters.regex("feature_normalized", "\\S"))))
    case GeneralScope(parent) =>
      Filters.and(Filters.equal("parent_asin", parent), Filters.equal("feedback_type", "general"))
  }

  private def string(row: Document, field: String): Option[String] =
    row.get[BsonString](field).map(_.getValue).filterNot(_.isBlank)

  // Best-effort redaction for common contact details, identifiers, and self-introductions.
  private val redactions = Vector(
    """(?i)[\p{L}\p{N}._%+\-]+@[\p{L}\p{N}.\-]+\.[\p{L}]{2,}""".r,
    """(?<!\w)\d{3}-\d{2}-\d{4}(?!\w)""".r,
    """(?<!\w)(?:\+?\d{1,3}[ .-]?)?(?:\(\d{3}\)|\d{3})[ .-]?\d{3}[ .-]?\d{4}(?!\w)""".r,
    """(?<!\w)(?:\d[ -]?){12,18}\d(?!\w)""".r,
    """(?i)\b\d{1,6}\s+(?:[\p{L}\p{N}.'-]+\s+){1,5}(?:street|st|road|rd|avenue|ave|lane|ln|drive|dr|boulevard|blvd|court|ct)\b\.?""".r,
    """(?i)\b(?:my name is|contact person:)\s+[\p{L}'-]+(?:\s+[\p{L}'-]+){0,2}""".r
  )

  private[llm] def prepare(row: Document): Option[FeedbackEvidence] = for {
    feedbackType <- string(row, "feedback_type")
    feature <- feedbackType match {
      case "general" => Some(None)
      case "feature" => string(row, "feature_normalized").map(Some(_))
      case _ => None
    }
    id <- string(row, "feedback_id")
    label <- string(row, "sentiment")
    sentiment <- allSentiments.find(_.label == label)
    raw <- string(row, "excerpt")
    // Strip markup and controls, then redact before truncating so truncation does not split a sensitive value first.
    cleaned = org.jsoup.Jsoup.parseBodyFragment(raw).text().replaceAll("[\\p{Cc}\\p{Cf}]", " ")
    redacted = redactions.foldLeft(cleaned) { (value, pattern) => pattern.replaceAllIn(value, "[redacted]") }
      .replaceAll("(?U)\\s+", " ").strip()
    visible = redacted.replace("[redacted]", "").strip()
    if visible.exists(_.isLetterOrDigit)
    excerpt = redacted.substring(0, redacted.offsetByCodePoints(0, math.min(320, redacted.codePointCount(0, redacted.length))))
  } yield FeedbackEvidence(id, excerpt, sentiment, feature)
}
