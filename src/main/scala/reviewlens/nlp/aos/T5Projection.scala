package reviewlens.nlp.aos

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Locale
import java.util.HexFormat
import java.util.regex.Pattern

/** Turns generated text into opinion candidates with traceable source evidence.
  * The model can generate plausible phrases absent from the review. Grounding helps
  * filter those phrases and ambiguous repeats. Even matching phrases can be associated
  * with the wrong product, feature or qualifier.
  */
private[nlp] object T5Projection {
  /** Zero-based, half-open UTF-16 positions in the cleaned text. */
  final case class Span(start: Int, end: Int)
  final case class Triplet(aspect: String, opinion: String, sentiment: String,
      target: Option[Span], evidence: Option[Span], reason: String, opinionId: Option[String],
      embeddingInput: Option[String]) {
    def retained: Boolean = reason.isEmpty
  }
  final case class Projection(native: Vector[Triplet], malformed: Vector[String], targetless: Vector[String]) {
    def retained: Vector[Triplet] = native.filter(_.retained)
  }
  private val polar = Set("positive","negative")
  private val labels = polar + "neutral"
  private val fact = """(?i)(?:it\s+)?(?:is|are|has|have|contains?|includes?|comes? with|features?|carried|used)(?: it)?[.!]?""".r
  private def normalized(value: String): String = value.toLowerCase(Locale.ROOT).strip()
  private val directLink = """(?iu)\s*(?:(?:is|are|was|were|feels?|sounds?|looks?|seems?|has been)\s+)?(?:(?:very|really|quite|still)\s+)?""".r
  private val expectation = """(?iu)\b(?:expected|assumed|thought)\s+(?:that\s+)?(?:the\s+|my\s+)?$""".r
  private val correction = """(?iu)^\s*[,;]?\s*(?:but|however|instead|yet)\b\s+\S""".r
  private val unspecified = Set("none","null","implicit","noaspectterm","product","it","this","works")
  private val temporalContext = """(?i)^\s+(?:at night|during the day|after (?:a|one|two|three|\d+) (?:days?|weeks?|months?|years?))\b""".r

  /** Locates whole phrases case-insensitively, allowing whitespace variation. */
  def find(phrase: String, text: String): Vector[Span] = {
    val terms = phrase.strip().split("(?U)\\s+").filter(_.nonEmpty)
    if (terms.isEmpty) Vector.empty
    else {
      val regex = ("(?iu)(?<![\\p{L}\\p{N}_])" + terms.map(Pattern.quote).mkString("(?U)\\s+") +
        "(?![\\p{L}\\p{N}_])").r
      regex.findAllMatchIn(text).map(m => Span(m.start,m.end)).toVector
    }
  }

  // Single-character substitutions preserve positions in the source string.
  private def glyphs(value: String): String = value.map {
    case '‐' | '‑' | '–' | '—' => '-'
    case '’' | '‘' => '\''
    case other => other
  }

  private def expectedRatherThanObserved(text: String, target: Span, opinion: Span): Boolean =
    target.end <= opinion.start &&
      expectation.findFirstIn(text.substring(math.max(0,target.start-48),target.start)).nonEmpty &&
      text.substring(target.end,opinion.start).matches("(?iu)\\s+(?:to\\s+be|would\\s+be|was)\\s+") &&
      correction.findFirstIn(text.substring(opinion.end)).nonEmpty

  /** Parses comma-separated aspect:opinion:sentiment fields from the model's response.
    * Keep diagnostics for malformed or rejected candidates. A grounded complaint
    * without a target can explain general fallback, without creating feature feedback.
    * Feature naming and aliases are applied later by FeedbackPipeline.
    */
  def project(id: String, parentAsin: String, text: String, raw: String, revised: Boolean = false): Projection = {
    val native = Vector.newBuilder[Triplet]
    val malformed = Vector.newBuilder[String]
    val targetless = Vector.newBuilder[String]
    val seen = scala.collection.mutable.Set.empty[(Span,Span,String)]
    raw.split(",").iterator.map(_.strip()).filter(value => value.nonEmpty && value != "noaspectterm:none:none")
      .foreach { field =>
        field.split(":", -1).map(_.strip()).toVector match {
          case Vector(aspect, opinion, polarity) if aspect.nonEmpty && opinion.nonEmpty && labels(normalized(polarity)) =>
            val label = normalized(polarity)
            def locations(phrase: String): Vector[Span] = {
              val exact = find(phrase,text)
              if (revised) (exact ++ find(glyphs(phrase),glyphs(text))).distinct else exact
            }
            val targets = locations(aspect)
            val opinions = locations(opinion)
            // With repeated phrases, accept a link only when one nearby pair fits the
            // allowed linking words. Two matches are enough to establish ambiguity.
            val direct = if (revised && targets.size * opinions.size > 1) {
              (for (a <- targets; o <- opinions if a.end <= o.start &&
                o.start-a.end <= 26 && directLink.pattern.matcher(text.substring(a.end,o.start)).matches()) yield (a,o))
                .take(2)
            } else Vector.empty
            val target = targets match { case Vector(point) => Some(point); case _ => direct match {
              case Vector((point,_)) => Some(point); case _ => None
            }}
            val evidence = opinions match { case Vector(point) => Some(point); case _ => direct match {
              case Vector((_,point)) => Some(point); case _ => None
            }}
            val groundedPair = for (a <- target; o <- evidence) yield (a,o,label)
            val reason =
              if (!polar(label)) "native_neutral"
              else if (unspecified(normalized(aspect)) || targets.isEmpty) {
                if (label == "negative") evidence.foreach(s => targetless += text.substring(s.start,s.end))
                "unsupported_or_unspecified_target"
              }
              else if (opinions.isEmpty) "ungrounded_opinion"
              else if (target.isEmpty || evidence.isEmpty) "ambiguous_offsets"
              else if (revised && expectedRatherThanObserved(text,target.get,evidence.get)) "contrasted_expectation"
              else if (fact.pattern.matcher(opinion).matches()) "factual_predicate"
              else if (target.exists(a => evidence.exists(o => a.start <= o.start && o.end <= a.end))) "opinion_inside_target"
              else if (groundedPair.exists(seen)) "duplicate"
              else ""
            // Hash source spans and polarity with review/product identity. This gives
            // the same opinion the same ID on replay, independent of feature aliases.
            val opinionId = if (reason.nonEmpty) None else groundedPair.map { key =>
              seen += key
              val (a,o,p) = key
              val canonical = Vector(id,parentAsin,a.start.toString,a.end.toString,o.start.toString,o.end.toString,p).mkString("\u001f")
              HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(UTF_8)))
            }
            val embedding = opinionId.flatMap(_ => for (a <- target; o <- evidence) yield {
              val tail = temporalContext.findPrefixOf(text.substring(o.end)).getOrElse("")
              val link = Option.when(a.end <= o.start)(text.substring(a.end,o.start))
                .filter(_.matches("(?i)\\s+(is|was)\\s+")).getOrElse(" ")
              text.substring(a.start,a.end) + link + text.substring(o.start,o.end) + tail
            })
            native += Triplet(aspect,opinion,label,target,evidence,reason,opinionId,embedding)
          case Vector(phrase, polarity) if normalized(polarity) == "negative" =>
            malformed += field
            find(phrase,text) match {
              case Vector(span) => targetless += text.substring(span.start,span.end)
              case _ => ()
            }
          case _ => malformed += field
        }
      }
    Projection(native.result(),malformed.result(),targetless.result().distinct)
  }
}
