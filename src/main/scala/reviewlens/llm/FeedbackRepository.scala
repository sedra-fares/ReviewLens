package reviewlens.llm

import java.util.concurrent.TimeUnit
import org.mongodb.scala.{MongoClient, MongoCollection}
import org.bson.conversions.Bson
import org.mongodb.scala.bson.{BsonArray, BsonInt32, BsonString, Document}
import org.mongodb.scala.model.{Filters, Sorts}
import reviewlens.llm.LlmModels._
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

/** Read-only access to the NLP feedback collection. */
final class FeedbackRepository private[llm] (collection: MongoCollection[Document],
                                              private[llm] val maxEvidence: Int)(implicit ec: ExecutionContext) {
  import FeedbackRepository._

  /** Read a bounded, sentiment-prioritized sample for an initial report. */
  def fetch(scope: ReportScope): Future[Vector[FeedbackEvidence]] = readScope(scope, scopeFilter(scope))

  /** Limit incremental reads to the supplied IDs within the report scope. */
  private[llm] def fetchUnprocessed(scope: ReportScope, feedbackIds: Set[String]): Future[Vector[FeedbackEvidence]] = {
    if (feedbackIds.isEmpty) Future.successful(Vector.empty)
    else readScope(scope, unprocessedFilter(scope, feedbackIds))
  }

  /** Seek directly past the previous product/feature key. General feedback has a null or absent feature. */
  private[llm] def nextScope(after: Option[ReportScope], through: Option[ReportScope] = None,
                             descending: Boolean = false): Future[Option[ReportScope]] = {
    val feature = Filters.and(Filters.equal("feedback_type", "feature"), Filters.regex("feature_normalized", "\\S"))
    val valid = Filters.and(Filters.regex("parent_asin", "\\S"), Filters.or(feature,
      Filters.and(Filters.equal("feedback_type", "general"), Filters.equal("feature_normalized", null: String))))
    def beyond(last: ReportScope): Bson = {
      val laterFeature = last match {
        case FeatureScope(_, name) => Filters.and(feature, Filters.gt("feature_normalized", name))
        case _: GeneralScope => feature
      }
      Filters.or(Filters.gt("parent_asin", last.parentAsin),
        Filters.and(Filters.equal("parent_asin", last.parentAsin), laterFeature))
    }
    val filter = Filters.and((Seq(valid) ++ after.map(beyond) ++ through.map(s => Filters.nor(beyond(s)))): _*)
    val order = if (descending) Sorts.descending("parent_asin", "feature_normalized")
                else Sorts.ascending("parent_asin", "feature_normalized")
    collection.find(filter).projection(Document("_id" -> 0, "parent_asin" -> 1, "feature_normalized" -> 1))
      .sort(order).limit(1).maxTime(10, TimeUnit.SECONDS)
      .headOption().map(_.map { row =>
        string(row, "feature_normalized").fold[ReportScope](GeneralScope(row.getString("parent_asin")))(
          FeatureScope(row.getString("parent_asin"), _))
      })
  }

  // Incomplete scans keep only a seek key and a bounded set of IDs, never customer text.
  private val partialScans = scala.collection.concurrent.TrieMap.empty[ReportScope, (String, Set[String])]

  private[llm] def pendingIds(scope: ReportScope, reports: ReportRepository, target: Int): Future[Set[String]] = {
    require(target >= 1 && target <= MaxEvidence)
    val pageSize = math.max(32, target)
    val deadline = 15.seconds.fromNow
    val textField = scope match {
      case _: FeatureScope => "opinion"
      case _: GeneralScope => "source_text"
    }
    val base = Filters.and(scopeFilter(scope), Filters.regex("feedback_id", "\\S"),
      Filters.in("sentiment", allSentiments.map(_.label): _*), Filters.regex(textField, "\\S"))
    // Limit before the indexed membership lookup. Return the seek key even for processed rows,
    // but project an excerpt only for pending feedback.
    def read(filter: Bson): Future[Seq[Document]] = {
      val excerpt = excerptProjection(textField)("excerpt")
      val pending = Document("$eq" -> BsonArray(BsonString("$committed"), BsonArray()))
      val projection = Document("_id" -> 0, "feedback_id" -> 1, "sentiment" -> 1,
        "excerpt" -> Document("$cond" -> Document("if" -> pending, "then" -> excerpt, "else" -> "$$REMOVE")))
      val pipeline = Seq(Document("$match" -> filter.toBsonDocument()), Document("$sort" -> Document("feedback_id" -> 1)),
        Document("$limit" -> pageSize), reports.committedLookup(scope), Document("$project" -> projection))
      collection.aggregate[Document](pipeline).maxTime(10, TimeUnit.SECONDS).toFuture()
    }
    def usable(rows: Seq[Document]): Iterator[String] =
      rows.iterator.flatMap(prepare(scope, _)).map(_.feedbackId)

    def page(after: Option[String], collected: Set[String], remainingPages: Int): Future[Set[String]] =
      read(after.fold(base)(id => Filters.and(base, Filters.gt("feedback_id", id)))).flatMap { rows =>
        val ids = collected ++ usable(rows).take(target - collected.size)
        if (ids.size >= target || rows.size < pageSize) {
          partialScans.remove(scope)
          Future.successful(ids)
        } else {
          val last = rows.last.getString("feedback_id")
          if (remainingPages == 1 || deadline.isOverdue()) {
            partialScans.update(scope, last -> ids)
            Future.successful(ids)
          } else page(Some(last), ids, remainingPages - 1)
        }
      }

    partialScans.get(scope) match {
      case Some((last, saved)) if saved.nonEmpty =>
        // A previous partial pass may have submitted some IDs or the source may have changed.
        read(Filters.and(base, Filters.in("feedback_id", saved.toSeq: _*))).flatMap(rows =>
          page(Some(last), usable(rows).take(target).toSet, 4))
      case resume => page(resume.map(_._1), Set.empty, 4)
    }
  }

  private def excerptProjection(textField: String): Document =
    Document("_id" -> 0, "feedback_id" -> 1, "sentiment" -> 1,
      "excerpt" -> Document("$substrCP" -> BsonArray(BsonString(s"$$$textField"), BsonInt32(0), BsonInt32(4096))))

  private def readScope(scope: ReportScope, group: Bson): Future[Vector[FeedbackEvidence]] = {
    // Feature records have an extracted opinion. General records use a review excerpt.
    val textField = scope match {
      case _: FeatureScope => "opinion"
      case _: GeneralScope => "source_text"
    }
    val base = Filters.and(group, Filters.regex("feedback_id", "\\S"),
      Filters.regex(textField, "\\S"))
    // MongoDB returns only the selected fields and bounds each excerpt before transmission.
    val projection = excerptProjection(textField)

    // Apply the order and limit in MongoDB. Exclude already selected IDs when filling spare slots.
    def read(sentiments: Vector[Sentiment], excluded: Vector[String], limit: Int): Future[Vector[Document]] = {
      val filter = if (excluded.isEmpty) base else Filters.and(base, Filters.nin("feedback_id", excluded: _*))
      collection.find(Filters.and(filter, Filters.in("sentiment", sentiments.map(_.label): _*)))
        .projection(projection).sort(evidenceSort).limit(limit).maxTime(10, TimeUnit.SECONDS)
        .toFuture().map(_.toVector)
    }

    // Prepare only the projected fields before any evidence reaches the prompt.
    select(maxEvidence, read).map(_.flatMap(prepare(scope, _)))
  }
}

object FeedbackRepository {
  val DefaultMaxEvidence = 10
  private[llm] val MaxEvidence = 1000
  private val allSentiments = Vector(Positive, Negative, Neutral)

  /** The caller owns the client and should create it with the existing MONGODB_URI. */
  def fromEnvironment(client: MongoClient, env: Map[String, String] = sys.env)
                     (implicit ec: ExecutionContext): FeedbackRepository = {
    val limit = env.get("LLM_MAX_EVIDENCE_RECORDS").fold(DefaultMaxEvidence) { value =>
      value.trim.toIntOption.filter(n => n >= 1 && n <= MaxEvidence).getOrElse(
        throw new IllegalArgumentException(s"LLM_MAX_EVIDENCE_RECORDS must be between 1 and $MaxEvidence"))
    }
    val name = env.getOrElse("MONGODB_FEEDBACK_COLLECTION", "feedback").trim
    require(name.nonEmpty, "MONGODB_FEEDBACK_COLLECTION must not be blank")
    new FeedbackRepository(client.getDatabase("reviewlens").getCollection(name), limit)
  }

  // Event time orders evidence. It does not determine which IDs are unprocessed.
  private[llm] val evidenceSort = Sorts.orderBy(Sorts.descending("event_timestamp"), Sorts.ascending("feedback_id"))

  private[llm] def scopeFilter(scope: ReportScope): Bson = scope match {
    case FeatureScope(parent, feature) =>
      Filters.and(Filters.equal("parent_asin", parent), Filters.equal("feature_normalized", feature),
        Filters.equal("feedback_type", "feature"))
    case GeneralScope(parent) =>
      Filters.and(Filters.equal("parent_asin", parent), Filters.equal("feedback_type", "general"))
  }

  // Intersect the caller's ID set with the exact feature or general scope.
  private[llm] def unprocessedFilter(scope: ReportScope, ids: Set[String]): Bson =
    Filters.and(scopeFilter(scope), Filters.in("feedback_id", ids.toVector.sorted: _*))

  // Reserve space for both polarities, then fill any unused slots in the same stable date/ID order.
  private[llm] def select(limit: Int,
                          read: (Vector[Sentiment], Vector[String], Int) => Future[Vector[Document]])
                         (implicit ec: ExecutionContext): Future[Vector[Document]] = {
    if (limit == 1) return read(allSentiments, Vector.empty, 1)
    val half = limit / 2
    val positive = read(Vector(Positive), Vector.empty, half)
    val negative = read(Vector(Negative), Vector.empty, half)
    positive.zip(negative).flatMap { case (pos, neg) =>
      // Alternate positive and negative evidence so budget trimming can retain both.
      val prioritized = (0 until math.max(pos.size, neg.size)).toVector.flatMap { index =>
        pos.lift(index).toVector ++ neg.lift(index)
      }
      if (prioritized.size == limit) Future.successful(prioritized)
      else {
        val ids = prioritized.flatMap(string(_, "feedback_id"))
        read(allSentiments, ids, limit - prioritized.size).map(prioritized ++ _)
      }
    }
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

  private[llm] def prepare(scope: ReportScope, row: Document): Option[FeedbackEvidence] = for {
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
  } yield FeedbackEvidence(id, scope match {
    case _: FeatureScope => Opinion(excerpt)
    case _: GeneralScope => SourceExcerpt(excerpt)
  }, sentiment)
}
