package reviewlens.llm

import java.time.{Clock, Instant}
import org.mongodb.scala.MongoClient
import reviewlens.llm.LlmModels._
import reviewlens.llm.ReportGenerator._
import reviewlens.llm.ReportRepository.StoredReport
import scala.collection.mutable
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.Using
import scala.util.control.NonFatal

object LlmReportJob {
  final case class Settings(intervalSeconds: Int, minimum: Int, sampleSize: Int = 100)

  private[llm] sealed trait Outcome
  private[llm] case object Committed extends Outcome
  private[llm] case object AlreadyProcessed extends Outcome
  private[llm] case object Insufficient extends Outcome
  private[llm] case object Deferred extends Outcome
  private[llm] case object Pending extends Outcome

  private[llm] final case class PassSummary(committed: Int, alreadyProcessed: Int, insufficient: Int,
      failedOrDeferred: Int, pendingPersistence: Int, remaining: Int) {
    def incomplete: Boolean = failedOrDeferred > 0 || pendingPersistence > 0 || remaining > 0
    override def toString: String =
      s"Reporting pass status=${if (incomplete) "incomplete" else "complete"} committed=$committed " +
        s"already_processed=$alreadyProcessed insufficient_new_feedback=$insufficient failed_or_deferred=$failedOrDeferred " +
        s"pending_persistence=$pendingPersistence remaining_in_sweep=$remaining"
  }

  private case object IncompleteRun extends IllegalStateException("One-time reporting ended with unresolved work")

  def settings(env: Map[String, String]): Settings = {
    def number(key: String, default: Int, max: Int = Int.MaxValue): Int =
      env.get(key).fold(default)(_.trim.toIntOption.filter(n => n > 0 && n <= max)
        .getOrElse(throw new IllegalArgumentException(s"$key must be between 1 and $max")))
    Settings(number("LLM_REPORT_INTERVAL_SECONDS", 60), number("LLM_MIN_NEW_FEEDBACK", 100, 100000),
      number("LLM_MAX_PRODUCT_SAMPLE", 100, 100))
  }

  def main(args: Array[String]): Unit = {
    val once = args.contains("--once")
    val small = args.contains("--include-small")
    require(args.forall(Set("--once", "--include-small")) && (!small || once),
      "Usage: LlmReportJob [--once [--include-small]]")
    implicit val ec: ExecutionContext = ExecutionContext.global
    val config = settings(sys.env)
    val llm = new LlmClient(LlmConfig.fromEnvironment())
    val uri = sys.env.getOrElse("MONGODB_URI", throw new IllegalArgumentException("MONGODB_URI is required"))
    val clock = Clock.systemUTC()
    try Using.resource(MongoClient(uri)) { mongo =>
      val started = System.nanoTime()
      val statistics = Await.result(SparkGridFSStatistics.fromEnvironment(mongo, sys.env), 90.seconds)
      println(f"Verified Spark SQL GridFS statistics at startup in ${(System.nanoTime() - started) / 1e9}%.3f s")
      val feedback = FeedbackRepository.fromEnvironment(mongo)
      val reports = ReportRepository(mongo)
      require(!Await.result(reports.hasLegacyReports(), 30.seconds),
        "Existing scoped reports require a migration decision before product reporting")
      Await.result(reports.initialize(), Duration.Inf)
      val generator = ReportGenerator(llm)
      val job = new LlmReportJob(feedback, reports, generator, statistics, config, clock)
      println("Reporting started with Spark SQL GridFS statistics")
      do {
        val summary = job.runOnce(small)
        if (once && summary.incomplete) throw IncompleteRun
        if (!once) Thread.sleep(config.intervalSeconds.toLong * 1000)
      } while (!once)
    } catch {
      case IncompleteRun => throw IncompleteRun
      case error: SparkGridFSStatistics.StartupFailure => throw error
      case error: IllegalArgumentException if error.getMessage.contains("migration decision") => throw error
      case NonFatal(error) => throw new IllegalStateException(s"Reporting stopped (${error.getClass.getSimpleName})")
    }
  }
}

/** One caller thread runs discovery, generation and persistence in sequence. */
private[llm] final class LlmReportJob(feedback: FeedbackRepository, reports: ReportRepository,
    generator: ReportGenerator, statistics: Map[String, ProductSnapshot], config: LlmReportJob.Settings, clock: Clock) {
  import LlmReportJob._

  private type Save = () => Future[StoredReport]
  private val pendingWrites = mutable.LinkedHashMap.empty[ReportScope, Save]
  private val failures = mutable.Map.empty[ReportScope, (Int, Instant)]
  private val products = statistics.toVector.sortBy(_._1)
  private var cursor = 0
  private def await[A](work: Future[A]): A = Await.result(work, Duration.Inf)

  private def ready(scope: ReportScope): Boolean =
    failures.get(scope).forall { case (_, next) => !clock.instant().isBefore(next) }

  private def defer(scope: ReportScope, reason: String): Outcome = {
    val exponent = failures.get(scope).fold(0)(_._1 + 1).min(8)
    failures.update(scope, exponent -> clock.instant().plusSeconds((5L << exponent).min(900)))
    println(s"Reporting deferred ($reason)")
    Deferred
  }

  // Retain the exact validated write intent while its outcome is unknown, even across polling passes.
  private def persist(scope: ReportScope, save: Save): Outcome = try {
    val stored = await(save())
    pendingWrites.remove(scope)
    failures.remove(scope)
    println(s"Report committed version=${stored.version} submitted=${stored.submittedFeedbackIds.size}")
    Committed
  } catch {
    case _: ReportRepository.StaleBase | ReportRepository.FeedbackAlreadyProcessed =>
      pendingWrites.remove(scope)
      defer(scope, "base or scope changed")
    case NonFatal(_) =>
      // Move this failed intent behind other pending saves for the next bounded retry pass.
      pendingWrites.remove(scope)
      pendingWrites.update(scope, save)
      defer(scope, "persistence")
      Pending
  }

  private def process(scope: ProductScope, snapshot: ProductSnapshot, minimum: Int): Outcome = {
    val previous = await(reports.previousState(scope))
    val priorIds = previous.fold(Set.empty[String])(_.report.analyzedFeedbackIds)
    if (!priorIds.subsetOf(snapshot.feedbackIds)) {
      return defer(scope, "feedback snapshot removed historical records")
    }
    val newIds = snapshot.feedbackIds -- priorIds
    if (previous.nonEmpty && newIds.isEmpty) return AlreadyProcessed
    if (newIds.size < minimum) return Insufficient
    val sample = await(feedback.productSample(scope, snapshot, newIds, config.sampleSize))
    val result: Either[Failure, Save] = generator.generateProduct(scope, snapshot, sample, previous.map(_.context), feedback.maxEvidence, logInference).map { report =>
      report.input match {
        case initial: InitialReport =>
          () => reports.saveInitial(GeneratedReport(initial, report.output, report.usage, report.timings))
        case incremental: IncrementalReport =>
          () => reports.saveIncremental(previous.get.report.version,
            GeneratedReport(incremental, report.output, report.usage, report.timings))
      }
    }
    result match {
      case Right(save) => persist(scope, save)
      case Left(ApiFailure(error)) => defer(scope, error.getClass.getSimpleName)
      case Left(InvalidReport(reason, batchNumber)) =>
        val productId = scope.parentAsin.replaceAll("[\\p{Cc}\\p{Cf}]", "?")
        defer(scope, s"InvalidReport product=$productId batch=$batchNumber reason=$reason")
      case Left(error) => defer(scope, error.getClass.getSimpleName)
    }
  }

  private def logInference(report: GeneratedReport[ReportInput]): Unit =
    println(s"Ollama batch submitted=${report.submittedFeedbackIds.size} usage=${report.usage} timings_ns=${report.timings}")

  /** Resume after the last visited scope when a pass reaches its 64-scope allowance. */
  def runOnce(includeSmall: Boolean = false): PassSummary = synchronized {
    val outcomes = mutable.Map.empty[ReportScope, Outcome]
    pendingWrites.iterator.filter { case (scope, _) => ready(scope) }.take(64).toVector
      .foreach { case (scope, save) => outcomes.update(scope, persist(scope, save)) }
    val batch = products.slice(cursor, cursor + 64)
    batch.foreach { case (product, snapshot) =>
      val scope = ProductScope(product)
      if (!outcomes.contains(scope)) {
        val outcome =
          if (pendingWrites.contains(scope)) Pending
          else if (!ready(scope)) Deferred
          else try process(scope, snapshot, if (includeSmall) 1 else config.minimum)
          catch { case NonFatal(error) => defer(scope, error.getClass.getSimpleName) }
        outcomes.update(scope, outcome)
      }
    }
    cursor += batch.size
    val remaining = products.size - cursor
    if (remaining == 0) cursor = 0
    def count(outcome: Outcome): Int = outcomes.valuesIterator.count(_ == outcome)
    val summary = PassSummary(count(Committed), count(AlreadyProcessed), count(Insufficient),
      count(Deferred), pendingWrites.size, remaining)
    println(summary)
    summary
  }
}
