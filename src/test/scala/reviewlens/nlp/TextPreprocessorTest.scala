package reviewlens.nlp

/** Protects model input cleanup without losing negation, punctuation or emojis.
  */
object TextPreprocessorTest {
  def main(args: Array[String]): Unit = {
    import TextPreprocessor._
    val cases = Seq(
      (null, null, false, false),
      ("", "", false, false),
      (" \t\n\u2003", "", false, false),
      ("Plain text, don't change me! 😀", "Plain text, don't change me! 😀", false, false),
      ("5 < 7 and x > y; use <unknown>", "5 < 7 and x > y; use <unknown>", false, false),
      ("Use <x>; <b>NOT</b> good.", "Use <x>; NOT good.", true, false),
      ("<p>First</p><div>Second<br>Third</div>", "First Second Third", true, false),
      ("A<b>!</b> No<br>thanks", "A! No thanks", true, false),
      ("<div>Not <b>good &amp; useful 😕", "Not good & useful 😕", true, true),
      ("&quot;It isn&#39;t good&#33;&quot; &#x1F642;", "\"It isn't good!\" 🙂", false, true),
      ("Text &bogus; and AT&T", "Text &bogus; and AT&T", false, false),
      ("&lt;b&gt;literal&lt;/b&gt;", "<b>literal</b>", false, true),
      ("Already &amp;amp; encoded", "Already &amp; encoded", false, true),
      ("<p>Hello\u00a0世界</p>\u202f👍", "Hello 世界 👍", true, false),
      ("<b title='a > b'>Great</b><!-- hidden -->", "Great", true, false))
    cases.foreach { case (input, expected, hasMarkup, hasEntity) =>
      val result = analyze(input)
      assert(result == Analysis(expected, hasMarkup, hasEntity), s"$input: $result")
    }
    println(s"PASS: ${cases.size} TextPreprocessor unit cases")
  }
}
