package reviewlens.nlp

import java.sql.Timestamp
import java.nio.file.Files
import org.apache.spark.sql.SparkSession
import reviewlens.nlp.aos.T5Projection
import reviewlens.streaming.KafkaStreamConsumer
import scala.jdk.CollectionConverters._
import scala.util.Using

/** Protects grounded offsets, binary records, stable IDs and fallback statuses.
  * Also checks that writing the same local batch again preserves its committed output.
  */
object FeedbackPipelineTest {
  import FeedbackPipeline._

  def main(args: Array[String]): Unit = {
    def project(text: String, raw: String, revised: Boolean = true) =
      T5Projection.project("fixture-id","parent",text,raw,revised)

    val repeat = "The camera is good. Put the camera in the bag."
    val recovered = project(repeat,"camera:good:positive")
    assert(project(repeat,"camera:good:positive",revised=false).retained.isEmpty)
    assert(recovered.retained.head.target.exists(s=>repeat.substring(s.start,s.end)=="camera" && s.start==4))
    assert(project("Camera is good. Camera is good.","camera:good:positive").retained.isEmpty)
    assert(project("The USB‑C port stopped working.","USB-C port:stopped working:negative").retained.size==1)
    val expectation = "I expected the battery to be terrible, but it lasts all day."
    assert(project(expectation,"battery:terrible:negative").native.head.reason=="contrasted_expectation")
    assert(project(expectation,"battery:terrible:negative",revised=false).retained.size==1)
    assert(project("The battery is not bad.","battery:not bad:positive").retained.size==1)
    assert(project("It has a USB-C port.","USB-C port:USB-C:positive").retained.isEmpty)
    assert(project("It has a battery.","battery:has:neutral").retained.isEmpty)
    assert(project("Camera is fine.","camera:wonderful:positive").retained.isEmpty)

    val text="The display is good but flickers."
    val original = Original("fixture-id","child","parent","user",4,"Title",text,1000L,new Timestamp(1000L),None,true)
    val input = Prepared(original,text)
    val evidence = Evidence("feature_scored",false,project(text,"display:good:positive,display:flickers:negative"),"",text)
    val result = resolve(input,evidence,None,attempted=false,defaultAliases)
    assert(result.review==original && result.feedback.size==2 && result.feedback.map(_.sentiment).toSet==Set("positive","negative"))
    assert(result.feedback.forall(_.feature_normalized.contains("screen")) && result.feedback.forall(_.feature_raw.contains("display")))
    assert(result.feedback.forall(r => text.substring(r.opinion_start.get,r.opinion_end.get)==r.opinion.get))
    assert(result.feedback.map(_.feedback_id).distinct.size==2)
    assert(result==resolve(input,evidence,None,attempted=false,defaultAliases))
    val cue = Evidence("insufficient_evidence",false,project("Died after two months.","Died after two months:negative"),"")
    assert(fallbackIndices(Vector(evidence,cue,Evidence("empty_text",false,EmptyProjection,""),
      Evidence("inference_failure",false,EmptyProjection,""))) == Vector(1,3))
    val general = resolve(input,cue,Some("negative"),attempted=true,defaultAliases)
    assert(general.feedback.head.fallback_reason.contains("targetless_complaint") && general.feedback.head.feature_raw.isEmpty)
    assert(general.feedback.head.opinion.isEmpty && general.feedback.head.feedback_type=="general")
    val failed = resolve(input,cue,None,attempted=true,defaultAliases)
    assert(failed.feedback.isEmpty && failed.review==original && failed.fallback_status=="inference_failure")
    val primaryFailure = resolve(input,Evidence("inference_failure",false,EmptyProjection,""),Some("negative"),true,defaultAliases)
    assert(primaryFailure.t5_status=="inference_failure" && primaryFailure.feedback.head.fallback_reason.contains("t5_inference_failure"))
    assert(TextPreprocessor.preprocess("<b>not bad 👍</b> USB-C!") == "not bad 👍 USB-C!")
    val spark = SparkSession.builder.master("local[2]").appName("ReviewLens feedback retry regression")
      .config("spark.ui.enabled","false").config("spark.driver.host","127.0.0.1").getOrCreate()
    val directory = Files.createTempDirectory("reviewlens-feedback-retry")
    try {
      KafkaStreamConsumer.writeLocalBatch(spark,directory,7L,Vector(result,general))
      KafkaStreamConsumer.writeLocalBatch(spark,directory,7L,Vector(failed))
      val files = Using.resource(Files.walk(directory))(_.iterator().asScala
        .filter(p => p.getFileName.toString.endsWith(".json")).toVector)
      assert(files.size==1)
      val committed = Files.readString(files.head)
      assert(committed.contains("\"fixture-id\"") && result.feedback.forall(f=>committed.contains(f.feedback_id)))
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      val savedGeneral = committed.linesIterator.map(mapper.readTree(_: String))
        .map(_.path("feedback").path(0)).find(_.path("feedback_type").asText() == "general").get
      assert(savedGeneral.path("feature_raw").isNull && savedGeneral.path("opinion_start").isNull)
    } finally {
      try spark.stop()
      finally Using.resource(Files.walk(directory))(_.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists))
    }
    println("PASS feedback regression: offsets, contrast, binary projection, normalization, retry IDs and failure preservation")
  }
}
