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

/** Implementations must verify full-scope counts at the cutoff and coverage of these candidate IDs. */
trait ScopedStatisticsProvider {
  def verified(scope: ReportScope, cutoff: Instant, ids: Set[String]): Future[Option[ReportStatistics]]
}

object LlmReportJob {
  final case class Settings(intervalSeconds: Int, minimum: Int, perMinute: Int, perDay: Int)

  def settings(env: Map[String, String]): Settings = {
    def number(key: String, default: Int, max: Int = Int.MaxValue): Int =
      env.get(key).fold(default)(_.trim.toIntOption.filter(n => n > 0 && n <= max)
        .getOrElse(throw new IllegalArgumentException(s"$key must be between 1 and $max")))
    Settings(number("LLM_REPORT_INTERVAL_SECONDS", 60), number("LLM_MIN_NEW_FEEDBACK", 2, FeedbackRepository.MaxEvidence),
      number("LLM_MAX_REQUESTS_PER_MINUTE", 2), number("LLM_MAX_REQUESTS_PER_DAY", 24))
  }

  // Used when tests exercise an unavailable snapshot.
  private[llm] val unavailable: ScopedStatisticsProvider = (_, _, _) => Future.successful(None)

  /** Only the sequential job uses this gate. Charge immediately before each actual HTTP attempt. */
  private[llm] final class RequestLimits(config: Settings, clock: Clock) {
    private val attempts = mutable.Queue.empty[Instant]
    private var resume = Instant.MIN
    def available: Boolean = {
      val now = clock.instant()
      attempts.dequeueWhile(t => !t.isAfter(now.minusSeconds(86400)))
      !now.isBefore(resume) && attempts.size < config.perDay &&
        attempts.reverseIterator.takeWhile(_.isAfter(now.minusSeconds(60))).size < config.perMinute
    }
    def call(send: => Either[LlmClient.Error, LlmClient.Completion]): Either[LlmClient.Error, LlmClient.Completion] = {
      require(available, "Request allowance exhausted")
      attempts.enqueue(clock.instant())
      val reply = send
      reply.left.foreach {
        case LlmClient.RateLimited(seconds, _) =>
          val now = clock.instant()
          val delay = seconds.getOrElse(60L).max(1L).min(Instant.MAX.getEpochSecond - now.getEpochSecond)
          resume = now.plusSeconds(delay)
        case _ => ()
      }
      reply
    }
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
    val limits = new RequestLimits(config, clock)
    try Using.resource(MongoClient(uri)) { mongo =>
      val started = System.nanoTime()
      val statistics = Await.result(SparkCsvStatistics.fromEnvironment(mongo, sys.env), 90.seconds)
      println(f"Verified Spark CSV statistics at startup in ${(System.nanoTime() - started) / 1e9}%.3f s")
      val feedback = FeedbackRepository.fromEnvironment(mongo)
      val reports = ReportRepository(mongo)
      Await.result(reports.initialize(), Duration.Inf)
      val generator = new ReportGenerator(feedback.fetch, feedback.fetchUnprocessed,
        (messages, name, schema, tokens) => limits.call(llm.complete(messages, name, schema, tokens)), llm.model, ReportGenerator.requestBudget(sys.env))
      val job = new LlmReportJob(feedback, reports, generator, statistics, config, limits, clock)
      println("Reporting started with Spark CSV statistics")
      do {
        job.runOnce(small)
        if (!once) Thread.sleep(config.intervalSeconds.toLong * 1000)
      } while (!once)
    } catch {
      case error: SparkCsvStatistics.StartupFailure => throw error
      case NonFatal(error) => throw new IllegalStateException(s"Reporting stopped (${error.getClass.getSimpleName})")
    }
  }
}

/** One caller thread runs discovery, generation and persistence in sequence. */
private[llm] final class LlmReportJob(feedback: FeedbackRepository, reports: ReportRepository,
    generator: ReportGenerator, statistics: ScopedStatisticsProvider, config: LlmReportJob.Settings,
    limits: LlmReportJob.RequestLimits, clock: Clock) {
  private type Save = () => Future[StoredReport]
  private val pendingWrites = mutable.LinkedHashMap.empty[ReportScope, Save]
  private val failures = mutable.Map.empty[ReportScope, (Int, Instant)]
  private var cursor = Option.empty[ReportScope]
  private var sweepEnd = Option.empty[ReportScope]
  private var stopped = false
  private def await[A](work: Future[A]): A = Await.result(work, Duration.Inf)

  private def ready(scope: ReportScope): Boolean =
    failures.get(scope).forall { case (_, next) => !clock.instant().isBefore(next) }

  private def defer(scope: ReportScope, reason: String): Unit = {
    val exponent = failures.get(scope).fold(0)(_._1 + 1).min(8)
    failures.update(scope, exponent -> clock.instant().plusSeconds((5L << exponent).min(900)))
    println(s"Reporting deferred ($reason)")
  }

  // Retain the exact validated write intent while its outcome is unknown, even across polling passes.
  private def persist(scope: ReportScope, save: Save): Unit = try {
    val stored = await(save())
    pendingWrites.remove(scope)
    failures.remove(scope)
    println(s"Report committed version=${stored.version} submitted=${stored.submittedFeedbackIds.size}")
  } catch {
    case _: ReportRepository.StaleBase | ReportRepository.FeedbackAlreadyProcessed | ReportRepository.MissingIssue =>
      pendingWrites.remove(scope)
      defer(scope, "base or scope changed")
    case NonFatal(_) =>
      // Move this failed intent behind other pending saves for the next bounded retry pass.
      pendingWrites.remove(scope)
      pendingWrites.update(scope, save)
      defer(scope, "persistence")
  }

  private def process(scope: ReportScope, minimum: Int): Unit = {
    val ids = await(feedback.pendingIds(scope, reports, math.max(minimum, feedback.maxEvidence)))
    if (ids.size < minimum) return
    val previous = await(reports.previousState(scope))
    val stats = await(statistics.verified(scope, clock.instant(), ids))
    if (stats.isEmpty) {
      println("Reporting deferred (statistics unavailable)")
      return
    }
    val result: Either[Failure, Save] = previous match {
      case None => await(generator.generateSelected(scope, ids, stats.get)).map(report => () => reports.saveInitial(report))
      case Some(base) => await(generator.generateIncremental(scope, ids, stats.get, base.context))
        .map(report => () => reports.saveIncremental(base.report.version, report))
    }
    result match {
      case Right(save) => persist(scope, save)
      case Left(ApiFailure(_: LlmClient.AuthenticationFailed | LlmClient.UnexpectedStatus(402 | 404, _))) =>
        stopped = true
        println("Reporting stopped (provider rejected configuration or credentials)")
      case Left(ApiFailure(error)) => defer(scope, error.getClass.getSimpleName)
      case Left(error) => defer(scope, error.getClass.getSimpleName)
    }
  }

  /** Resume after the last visited scope when a pass exhausts its quota or its 64-scope allowance. */
  def runOnce(includeSmall: Boolean = false): Unit = synchronized {
    require(!stopped, "Reporting stopped after a nonretryable provider error")
    pendingWrites.iterator.filter { case (scope, _) => ready(scope) }.take(64).toVector
      .foreach { case (scope, save) => persist(scope, save) }
    var visited = 0
    var finished = false
    while (!finished && !stopped && visited < 64 && limits.available) {
      try {
        // Freeze the upper scope key so a stream of newly appended keys cannot prevent wraparound.
        if (sweepEnd.isEmpty) sweepEnd = await(feedback.nextScope(None, descending = true))
        val next = sweepEnd.flatMap(_ => await(feedback.nextScope(cursor, sweepEnd)))
        next match {
          case None =>
            finished = visited > 0 || cursor.isEmpty
            cursor = None
            sweepEnd = None
          case Some(scope) =>
            cursor = Some(scope)
            visited += 1
            if (ready(scope) && !pendingWrites.contains(scope)) {
              try process(scope, if (includeSmall) 1 else config.minimum)
              catch { case NonFatal(error) => defer(scope, error.getClass.getSimpleName) }
            }
        }
      } catch {
        case NonFatal(error) =>
          println(s"Discovery deferred (${error.getClass.getSimpleName})")
          finished = true
      }
    }
    require(!stopped, "Reporting stopped after a nonretryable provider error")
    println(s"Reporting pass complete scopes=$visited pending_writes=${pendingWrites.size}")
  }
}
