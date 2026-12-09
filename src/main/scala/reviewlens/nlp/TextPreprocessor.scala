package reviewlens.nlp

import java.util.Locale

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, udf}
import org.jsoup.Jsoup
import org.jsoup.parser.{Parser, Tag}

/** Prepares a model-input copy of the review body. Validating the original dataset
  * still leaves HTML fragments and entities that would distract the models.
  */
object TextPreprocessor {
  final case class Analysis(nlpText: String, hasMarkup: Boolean, hasEntity: Boolean)

  private val whitespace = "(?U)\\s+".r
  private val htmlToken =
    """(?is)<!--.*?(?:-->|\z)|<!doctype\s+html\s*>|</?([a-z][a-z0-9:-]*)(?=[\s/>])(?:[^"'<>]|"[^"]*"|'[^']*')*>""".r
  private val entity = """&(?:#[0-9]+|#[xX][0-9a-fA-F]+|[a-zA-Z][a-zA-Z0-9]*);""".r

  private def markup(text: String) = htmlToken.findAllMatchIn(text).filter { token =>
    Option(token.group(1)).forall(tag => Tag.isKnownTag(tag.toLowerCase(Locale.ROOT)))
  }

  private def entities(text: String) = entity.findAllIn(text)
    .filter(value => Parser.unescapeEntities(value, false) != value)

  def normalizeWhitespace(text: String): String =
    whitespace.replaceAllIn(text, " ").trim

  /** Recognizes known HTML tags, comments and the HTML doctype. Decodes recognized
    * semicolon-terminated named or numeric entities and collapses whitespace.
    * Null stays null. A fragment with no remaining text yields an empty string,
    * which the live pipeline skips before model inference.
    */
  def analyze(text: String): Analysis = {
    if (text == null) return Analysis(null, false, false)

    val tags = markup(text).toVector
    val hasEntity = entities(text).hasNext
    val decoded = if (tags.nonEmpty) {
      // Shield literal angle brackets outside recognized markup so expressions like
      // “< 5 ms” survive Jsoup. Case, negation, emojis and technical punctuation carry meaning.
      val fragment = new StringBuilder
      var cursor = 0
      tags.foreach { token =>
        fragment.append(text.substring(cursor, token.start).replace("<", "&lt;"))
        fragment.append(token.matched)
        cursor = token.end
      }
      fragment.append(text.substring(cursor).replace("<", "&lt;"))
      Jsoup.parseBodyFragment(fragment.toString).body().text()
    } else if (hasEntity) Parser.unescapeEntities(text, false)
    else text

    Analysis(normalizeWhitespace(decoded), tags.nonEmpty, hasEntity)
  }

  def preprocess(text: String): String = analyze(text).nlpText

  /** Adds cleaned text and markup flags to a DataFrame with an original text column. */
  def transform(reviews: DataFrame): DataFrame = {
    val inspect = udf((text: String) => analyze(text))
    reviews.withColumn("_text_analysis", inspect(col("text")))
      .withColumn("nlp_text", col("_text_analysis.nlpText"))
      .withColumn("has_html_markup", col("_text_analysis.hasMarkup"))
      .withColumn("has_html_entity", col("_text_analysis.hasEntity"))
      .drop("_text_analysis")
  }

  // Expose only known formatting tokens, never raw review text or tag attributes.
  private[nlp] def safeExamples(text: String): Seq[String] = {
    if (text == null) return Seq.empty
    val safeTags = markup(text).flatMap { token =>
      Option(token.group(1)).map(_.toLowerCase(Locale.ROOT)).filter(Set("br", "p", "b", "i", "div", "strong", "em", "span"))
        .map(name => if (token.matched.startsWith("</")) s"</$name>" else s"<$name>")
    }
    val safeEntities = entities(text).filter { value =>
      Parser.unescapeEntities(value, false).forall(c => "&\"'<> ".contains(c) || Character.isSpaceChar(c))
    }
    (safeTags ++ safeEntities).toVector.distinct
  }
}
