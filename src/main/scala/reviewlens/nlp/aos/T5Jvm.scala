package reviewlens.nlp.aos

import java.nio.file.{Files, Path, Paths}
import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer
import ai.onnxruntime.{OnnxTensor, OnnxValue, OrtEnvironment, OrtSession}
import com.fasterxml.jackson.databind.ObjectMapper
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.{Using, Try}

/** Pins the T5 aspect-opinion-sentiment checkpoint and its local export layout. */
private[nlp] object T5Jvm {
  val assets: Path = Paths.get("target/absa-study/final-t5-onnx")
  val source: Path = Paths.get("target/absa-study/opinion-aware/aspect-opinion-sentiment_AOS-triplet")
  val output: Path = Paths.get("artifacts/nlp_evaluation/final_t5_validation")
  val mapper = new ObjectMapper
  val modelId = "tafseer-nayeem/aspect-opinion-sentiment_AOS-triplet"
  val revision = "e4fec879a129fd46de1c9822a7d8c25244781219"

  final case class Input(text: String, retained: String, ids: Vector[Long])
  final case class Result(input: Input, generated: Vector[Long], raw: String)
  final case class Timed(rows: Vector[Result], tokenizationNanos: Long, generationNanos: Long)
}

/** Runs the pinned checkpoint in the JVM through exported ONNX graphs and the
  * original DJL tokenizer. This keeps Python in the offline export workflow.
  * Serving uses cached FP32 because the INT8 comparison changed some extracted opinions.
  * One instance owns the tokenizer and native sessions for the lifetime of its caller.
  * Load errors reach the caller. FeedbackPipeline records failures during review inference.
  */
private[nlp] final class T5Jvm(threads: Int, quantized: Boolean = false, uncached: Boolean = false,
    graphDirectory: Path = T5Jvm.assets, tokenizerFile: Path = T5Jvm.source.resolve("tokenizer.json")) extends AutoCloseable {
  import T5Jvm._
  private val settings = mapper.readTree(Files.readString(graphDirectory.resolve("metadata.json")))
  require(settings.get("revision").asText == revision)
  private val layers = settings.get("layers").asInt
  private val limit = settings.get("max_source").asInt
  private val maxGenerated = settings.get("max_generated").asInt
  private val eos = settings.get("eos").asLong
  private val pad = settings.get("pad").asLong
  private val start = settings.get("start").asLong
  private val prompt = mapper.readTree(Files.readString(graphDirectory.resolve("prompt.json")))
  private val prefix = prompt.get("prefix").asText
  private val suffix = prompt.get("suffix").asText
  private val environment = OrtEnvironment.getEnvironment
  private val acquired = ArrayBuffer.empty[AutoCloseable]

  // Register native allocations as they open so partial initialization can release them.
  private def own[A <: AutoCloseable](resource: A): A = {
    acquired += resource
    resource
  }

  private val (tokenizer, encoder, initial, step) = try {
    def open(name: String): OrtSession = Using.resource(new OrtSession.SessionOptions) { options =>
      options.setIntraOpNumThreads(threads)
      options.setInterOpNumThreads(1)
      options.setMemoryPatternOptimization(false)
      val file = if (quantized) s"${name}_int8.onnx" else s"$name.onnx"
      own(environment.createSession(graphDirectory.resolve(file).toString, options))
    }
    val tok = own(HuggingFaceTokenizer.newInstance(tokenizerFile,
      Map("truncation" -> "false", "padding" -> "false").asJava))
    (tok, open("encoder"), open(if (uncached) "full" else "initial"), Option.unless(uncached)(open("step")))
  } catch {
    case scala.util.control.NonFatal(error) => close(); throw error
  }

  private val available = limit - tokenizer.encode(prefix + suffix).getIds.length
  private val cacheKinds = Vector("k", "v", "cross_k", "cross_v")

  /** Fits the prompt and cleaned review into the export's 512-token source budget.
    * Long inputs keep a prefix, preferably ending at a word boundary. Tokenizer
    * character indices are converted to JVM UTF-16 offsets before slicing.
    */
  def encode(text: String): Input = {
    def ids(body: String): Vector[Long] = tokenizer.encode(prefix + body + suffix).getIds.toVector
    val full = ids(text)
    if (full.size <= limit) Input(text, text, full)
    else {
      val plain = tokenizer.encode(text, false, false)
      val end = plain.getCharTokenSpans()(available - 1).getEnd
      val endUtf16 = text.offsetByCodePoints(0, end)
      val words = "(?U)\\S+".r.findAllMatchIn(text).map(_.end).filter(_ <= endUtf16).toVector
      val ends = if (words.isEmpty) Vector(endUtf16) else words
      val retained = ends.reverseIterator.map(text.substring(0, _)).find(ids(_).size <= limit).getOrElse("")
      Input(text, retained, ids(retained))
    }
  }

  /** Runs and times both stages for parity tests and offline experiments. */
  def predict(texts: Vector[String]): Timed = {
    val started = System.nanoTime()
    val inputs = texts.map(encode)
    val tokenization = System.nanoTime() - started
    val generation = System.nanoTime()
    val rows = generate(inputs)
    Timed(rows, tokenization, System.nanoTime() - generation)
  }

  /** Accepts a nonempty batch of encoded inputs and returns decoded model strings
    * in the same order. The export caps greedy decoding at 250 tokens per row.
    */
  def generate(inputs: Vector[Input]): Vector[Result] = {
    require(inputs.nonEmpty)
    val width = inputs.map(_.ids.size).max
    def run(session: OrtSession, values: Map[String, OnnxTensor]): OrtSession.Result =
      session.run(values.filter { case (name, _) => session.getInputNames.contains(name) }.asJava)
    def tensor(result: OrtSession.Result, name: String): OnnxTensor =
      result.get(name).orElseThrow().asInstanceOf[OnnxTensor]
    def next(result: OrtSession.Result): Array[Long] = tensor(result, "token").getValue.asInstanceOf[Array[Long]]

    // Batch tensors have shape [reviews, tokens]. Right padding gives them a uniform
    // width and the attention mask marks real tokens with 1 and padding with 0.
    Using.Manager { use =>
      val ids = use(OnnxTensor.createTensor(environment, inputs.map(_.ids.padTo(width, pad).toArray).toArray))
      val mask = use(OnnxTensor.createTensor(environment, inputs.map(r =>
        Vector.fill(r.ids.size)(1L).padTo(width, 0L).toArray).toArray))
      val encoded = use(run(encoder, Map("ids" -> ids, "mask" -> mask)))
      val hidden = tensor(encoded, "hidden")
      if (uncached) {
        val generated = Vector.fill(inputs.size)(ArrayBuffer(start))
        var position = 0
        while (position < maxGenerated && generated.exists(_.last != eos)) {
          val tokens = Using.resource(OnnxTensor.createTensor(environment,generated.map(_.toArray).toArray)) { packed =>
            Using.resource(run(initial,Map("ids" -> packed, "mask" -> mask, "hidden" -> hidden)))(next)
          }
          generated.zip(tokens).foreach { case (row, token) => row += (if (row.last == eos) eos else token) }
          position += 1
        }
        inputs.zip(generated).map { case (input, tokens) =>
          val rest = tokens.drop(1).toVector
          val trimmed = if (rest.contains(eos)) rest.take(rest.indexOf(eos)+1) else rest
          Result(input,trimmed,tokenizer.decode(trimmed.toArray,true))
        }
      } else {
      // The first decoder step consumes a start token. Cross-attention cache remains
      // fixed for this encoder output. Self-attention cache grows as new tokens arrive.
      // Cache tensors borrow their owning result's memory, so keep the owners alive
      // until the next ONNX step returns. The manager closes the initial result.
      val initialIds = use(OnnxTensor.createTensor(environment, Array.fill(inputs.size, 1)(start)))
      val primed = use(run(initial, Map("ids" -> initialIds, "mask" -> mask, "hidden" -> hidden)))
      val generated = Vector.fill(inputs.size)(ArrayBuffer.empty[Long])
      val cross = (for (layer <- 0 until layers; kind <- cacheKinds.drop(2))
        yield s"c_${layer}_$kind" -> tensor(primed, s"p_${layer}_$kind")).toMap
      var current = primed
      var position = 0
      try {
        while (position < maxGenerated && generated.exists(tokens => tokens.lastOption.forall(_ != eos))) {
          // The graphs return the greedy token ID per row. A row stops collecting
          // tokens at end-of-sequence, while the rest of the batch may continue.
          val previous = next(current)
          generated.zip(previous).foreach { case (tokens, token) =>
            if (tokens.lastOption.forall(_ != eos)) tokens += token
          }
          position += 1
          if (position < maxGenerated && generated.exists(tokens => tokens.lastOption.forall(_ != eos))) {
            val self = (for (layer <- 0 until layers; kind <- cacheKinds.take(2))
              yield s"c_${layer}_$kind" -> tensor(current, s"p_${layer}_$kind")).toMap
            val stepResult = Using.resource(OnnxTensor.createTensor(environment, previous.map(Array(_)))) { stepIds =>
              run(step.get, self ++ cross ++ Map("ids" -> stepIds, "mask" -> mask, "hidden" -> hidden))
            }
            if (current ne primed) current.close()
            current = stepResult
          }
        }
        inputs.zip(generated).map { case (input, tokens) =>
          Result(input, tokens.toVector, tokenizer.decode(tokens.toArray, true))
        }
      } finally if (current ne primed) current.close()
      }
    }.get
  }

  override def close(): Unit = {
    val resources = acquired.toVector.reverse
    acquired.clear()
    resources.foreach(resource => Try(resource.close()))
  }
}
