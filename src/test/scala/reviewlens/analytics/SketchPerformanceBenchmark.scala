package reviewlens.analytics

import java.io.ByteArrayInputStream
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd, SparkListenerJobStart, SparkListenerTaskEnd}
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.storage.StorageLevel
import org.apache.spark.util.sketch.CountMinSketch
import reviewlens.analytics.FeedbackAnalyticsSupport._
import scala.collection.mutable

/** Standalone local Spark benchmark. The only production data operation is a feedback read. */
object SketchPerformanceBenchmark {
  private val Partitions = 4
  private val SampleMs = 5L

  private case class Result(rows: Array[Row], cmsBytes: Option[Array[Byte]] = None) {
    def counts: Map[Seq[Any], Long] = {
      val values = rows.iterator.map(row => row.toSeq.dropRight(1) -> row.getLong(row.size - 1)).toMap
      require(values.size == rows.length, "Duplicate output group")
      values
    }
  }

  private case class Trial(group: String, workload: String, method: String, round: Int, order: Int,
      elapsedMs: Double, heapBefore: Long, heapPeak: Long) {
    def heapIncrease: Long = heapPeak - heapBefore
  }

  private case class TaskMemory(tasks: Long = 0, maxExecutionBytes: Long = 0, memorySpilledBytes: Long = 0,
      diskSpilledBytes: Long = 0)

  // The listener queue is drained by observing completion of a final, separately tagged Spark job.
  private class SparkMemory extends SparkListener {
    val drained = new CountDownLatch(1)
    private val stages = mutable.Map.empty[Int, String]
    private val measurements = mutable.Map.empty[String, TaskMemory]
    private var barrierJob = -1

    override def onJobStart(event: SparkListenerJobStart): Unit = {
      Option(event.properties).flatMap(props => Option(props.getProperty("spark.jobGroup.id"))).foreach { group =>
        if (group == "benchmark-barrier") barrierJob = event.jobId
        else if (group.startsWith("benchmark-trial-")) event.stageIds.foreach(stages.update(_, group))
      }
    }

    override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
      for (group <- stages.get(event.stageId); metrics <- Option(event.taskMetrics) if event.taskInfo.successful) {
        val previous = measurements.getOrElse(group, TaskMemory())
        measurements(group) = TaskMemory(previous.tasks + 1,
          math.max(previous.maxExecutionBytes, metrics.peakExecutionMemory),
          previous.memorySpilledBytes + metrics.memoryBytesSpilled,
          previous.diskSpilledBytes + metrics.diskBytesSpilled)
      }
    }

    override def onJobEnd(event: SparkListenerJobEnd): Unit =
      if (event.jobId == barrierJob) drained.countDown()

    def forTrial(trial: Trial): TaskMemory = {
      val memory = measurements.getOrElse(trial.group, TaskMemory())
      require(memory.tasks > 0, s"Missing Spark task measurements for ${trial.group}")
      memory
    }
  }

  private case class Comparison(workload: String, inputRows: Long, exact: Result, approximate: Result,
      trials: Seq[Trial], theoreticalHllBytesPerGroup: Option[Long])

  private def grouped(input: DataFrame, keys: Seq[String], count: Column): Result =
    Result(input.groupBy(keys.map(col): _*).agg(count.alias("estimate")).collect())

  private def approximateCms(input: DataFrame): Result = {
    val bytes = cmsSketch(input)
    val broadcast = input.sparkSession.sparkContext.broadcast(bytes)
    try {
      // Enumerate observed groups without counting them. The sketch cannot supply its own keys.
      val rows = input.select(CmsKeys.map(col): _*).distinct().rdd.mapPartitions { groups =>
        val sketch = CountMinSketch.readFrom(new ByteArrayInputStream(broadcast.value))
        groups.map { group =>
          Row.fromSeq(group.toSeq.dropRight(1) :+ sketch.estimateCount(group.getString(group.size - 1)))
        }
      }.collect()
      Result(rows, Some(bytes))
    } finally broadcast.destroy()
  }

  private def measure(spark: SparkSession, workload: String, method: String, round: Int, order: Int)(
      run: => Result): (Trial, Result) = {
    val sc = spark.sparkContext
    val group = s"benchmark-trial-$workload-$round-$method"
    val heap = ManagementFactory.getMemoryMXBean
    val before = heap.getHeapMemoryUsage.getUsed
    val peak = new AtomicLong(before)
    val sampler = Executors.newSingleThreadScheduledExecutor()
    def sample(): Unit = {
      peak.accumulateAndGet(heap.getHeapMemoryUsage.getUsed, (a, b) => math.max(a, b))
    }
    try {
      sc.setJobGroup(group, group)
      sampler.scheduleAtFixedRate(() => sample(), SampleMs, SampleMs, TimeUnit.MILLISECONDS)
      val start = System.nanoTime()
      val result = run
      val millis = (System.nanoTime() - start) / 1e6
      sample()
      sampler.shutdown()
      require(sampler.awaitTermination(5, TimeUnit.SECONDS), "Heap sampler did not stop")
      Trial(group, workload, method, round, order, millis, before, peak.get()) -> result
    } finally {
      sc.clearJobGroup()
      sampler.shutdownNow()
    }
  }

  private def compare(name: String, filtered: DataFrame, warmups: Int, repetitions: Int,
      hllPayload: Option[Long])(exact: DataFrame => Result, approximate: DataFrame => Result): Comparison = {
    val input = filtered.persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val inputRows = input.count()
      require(inputRows > 0, s"No eligible feedback for $name")
      val variants = Vector("exact" -> exact, "approximate" -> approximate)
      for (round <- 0 until warmups; (_, run) <- if (round % 2 == 0) variants else variants.reverse) run(input)
      val reference = mutable.Map.empty[String, (Result, Map[Seq[Any], Long])]
      val trials = for {
        round <- 1 to repetitions
        ((method, run), index) <- (if (round % 2 == 1) variants else variants.reverse).zipWithIndex
      } yield {
        val (trial, result) = measure(input.sparkSession, name, method, round, index + 1)(run(input))
        val counts = result.counts
        require(reference.getOrElseUpdate(method, result -> counts)._2 == counts,
          s"$method results differed between repetitions for $name")
        trial
      }
      val (exactResult, exactCounts) = reference("exact")
      val (approximateResult, approximateCounts) = reference("approximate")
      require(exactCounts.nonEmpty && exactCounts.keySet == approximateCounts.keySet, s"Output keys differ for $name")
      Comparison(name, inputRows, exactResult, approximateResult, trials, hllPayload)
    } finally input.unpersist(blocking = true)
  }

  private def fixture(spark: SparkSession): DataFrame = {
    import spark.implicits._
    Seq(
      ("f1", "P", "battery", " Positive ", "Feature", "u1"),
      ("f2", "P", "battery", "positive", " feature ", "u1"),
      ("f3", "P", "battery", "positive", "feature", "u2"),
      ("f4", "P", "battery", "positive", "feature", " "),
      ("f5", "P", "battery", "positive", "feature", null),
      ("f6", "P", "screen", null, "feature", "u2"),
      ("skip-blank", "P", " ", "positive", "feature", "u1"),
      ("skip-type", "P", "battery", "positive", null, "u1"),
      (null, "P", "battery", "positive", "feature", "u3"),
      ("g1", "P", "battery", " Negative ", " general ", "u1"),
      ("g2", "P", null, "negative", "general", "u1"),
      ("g3", "P", null, "negative", "general", "u3"),
      ("g4", "P", null, "negative", "general", " ")
    ).toDF("feedback_id", "parent_asin", "feature_normalized", "sentiment", "feedback_type", "user_id")
  }

  private def verifyFixture(results: Seq[Comparison]): Unit = {
    val expected = Seq(
      Map(Seq("P", "battery", "positive") -> 5L, Seq("P", "screen", null) -> 1L),
      Map(Seq("P", "battery", "positive") -> 2L, Seq("P", "screen", null) -> 1L),
      Map(Seq("P", "negative") -> 2L))
    results.zip(expected).foreach { case (comparison, counts) =>
      require(comparison.exact.counts == counts && comparison.approximate.counts == counts,
        s"Fixture mismatch for ${comparison.workload}")
    }
  }

  private def median(values: Seq[Double]): Double = {
    val sorted = values.sorted
    (sorted((sorted.size - 1) / 2) + sorted(sorted.size / 2)) / 2
  }

  private def ratio(numerator: Double, denominator: Double): String =
    if (denominator == 0) "" else (numerator / denominator).toString

  private def writeCsv(out: Path, name: String, header: String, rows: Seq[Seq[Any]]): Unit =
    Files.writeString(out.resolve(name), (header +: rows.map(_.mkString(","))).mkString("", "\n", "\n"))

  private def writeResults(out: Path, comparisons: Seq[Comparison], memory: SparkMemory): Unit = {
    val trials = comparisons.flatMap(_.trials).map { t =>
      val task = memory.forTrial(t)
      Seq(t.workload, t.method, t.round, t.order, t.elapsedMs, t.heapBefore, t.heapPeak, t.heapIncrease,
        task.tasks, task.maxExecutionBytes, task.memorySpilledBytes, task.diskSpilledBytes)
    }
    writeCsv(out, "trials.csv",
      "workload,method,round,order,wall_ms,heap_before_bytes,peak_sampled_heap_bytes,heap_increase_bytes," +
        "successful_tasks,max_task_peak_execution_bytes,memory_spilled_bytes,disk_spilled_bytes", trials)

    val summary = comparisons.map { c =>
      val exact = c.exact.counts
      val approximate = c.approximate.counts
      val errors = exact.toSeq.map { case (group, value) => approximate(group) - value }
      val relative = exact.toSeq.map { case (group, value) =>
        if (value == 0) 0.0 else math.abs(approximate(group) - value).toDouble / value
      }
      val (exactTrials, approxTrials) = c.trials.partition(_.method == "exact")
      val exactMs = median(exactTrials.map(_.elapsedMs))
      val approxMs = median(approxTrials.map(_.elapsedMs))
      val exactHeap = median(exactTrials.map(_.heapIncrease.toDouble))
      val approxHeap = median(approxTrials.map(_.heapIncrease.toDouble))
      val exactTask = median(exactTrials.map(t => memory.forTrial(t).maxExecutionBytes.toDouble))
      val approxTask = median(approxTrials.map(t => memory.forTrial(t).maxExecutionBytes.toDouble))
      val cmsPayloadBytes = c.approximate.cmsBytes.map { bytes =>
        val sketch = CountMinSketch.readFrom(new ByteArrayInputStream(bytes))
        sketch.width().toLong * sketch.depth() * 8
      }
      Seq(c.workload, c.inputRows, exact.size, errors.count(_ == 0), errors.sum.toDouble / errors.size,
        errors.map(math.abs).sum.toDouble / errors.size, relative.sum / relative.size, errors.map(math.abs).max,
        exactMs, approxMs, ratio(exactMs, approxMs), exactHeap, approxHeap, ratio(exactHeap, approxHeap),
        exactTask, approxTask, ratio(exactTask, approxTask), c.approximate.cmsBytes.fold("")(_.length.toString),
        cmsPayloadBytes.fold("")(_.toString), c.theoreticalHllBytesPerGroup.fold("")(_.toString))
    }
    writeCsv(out, "summary.csv",
      "workload,input_rows,groups,exact_matches,mean_signed_error,mae,mean_relative_error,max_absolute_error," +
        "exact_median_ms,approx_median_ms,exact_over_approx_time,exact_median_heap_increase_bytes," +
        "approx_median_heap_increase_bytes,exact_over_approx_heap_increase,exact_median_max_task_execution_bytes," +
        "approx_median_max_task_execution_bytes,exact_over_approx_max_task_execution," +
        "cms_serialized_sketch_bytes,cms_counter_payload_bytes,hll_theoretical_register_bytes_per_group", summary)
  }

  def main(args: Array[String]): Unit = {
    require(args.length == 4 && Set("--atlas", "--fixture")(args(0)),
      "Usage: SketchPerformanceBenchmark {--atlas|--fixture} NEW_OUTPUT_DIRECTORY WARMUPS REPETITIONS")
    val useFixture = args(0) == "--fixture"
    val warmups = args(2).toInt
    val repetitions = args(3).toInt
    require(warmups >= 2 && repetitions >= 2, "Use at least two warm-ups and two measured rounds per variant")
    val out = Path.of(args(1)).toAbsolutePath.normalize()
    Files.createDirectories(out.getParent)
    Files.createDirectory(out)
    val spark = SparkSession.builder().appName("ReviewLens-SketchPerformanceBenchmark")
      .master(s"local[$Partitions]").config("spark.sql.shuffle.partitions", Partitions)
      .config("spark.sql.adaptive.enabled", false).config("spark.ui.enabled", false)
      .config("spark.redaction.regex", "(?i)secret|password|token|access[.]key|uri")
      .config("spark.sql.redaction.options.regex", "(?i)url|uri").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val memory = new SparkMemory
      spark.sparkContext.addSparkListener(memory)
      val source = if (useFixture) fixture(spark) else readFeedback(spark)
      val input = normalizedFeedback(source.select(
        "feedback_id", "parent_asin", "feature_normalized", "sentiment", "feedback_type", "user_id"))
        .repartition(Partitions).localCheckpoint(eager = true)
      val eligibleUsers = hllFeedback(input)
      // Spark packs ten 6-bit registers per Long and reserves one extra word.
      val precision = math.ceil(2 * math.log(1.106 / HllRelativeSD) / math.log(2)).toInt
      val hllPayload = Some(((1L << precision) / 10 + 1) * 8)
      val comparisons = Seq(
        compare("cms_feature", cmsFeedback(input), warmups, repetitions, None)(
          df => Result(groupedCmsExact(df)), approximateCms),
        compare("hll_feature", featureFeedback(eligibleUsers), warmups, repetitions, hllPayload)(
          df => grouped(df, FeatureKeys, hllExactCount), df => grouped(df, FeatureKeys, hllEstimatedCount)),
        compare("hll_general", generalFeedback(eligibleUsers), warmups, repetitions, hllPayload)(
          df => grouped(df, GeneralKeys, hllExactCount), df => grouped(df, GeneralKeys, hllEstimatedCount)))
      if (useFixture) verifyFixture(comparisons)
      spark.sparkContext.setJobGroup("benchmark-barrier", "Drain Spark listener events")
      try spark.sparkContext.parallelize(Seq(1), 1).count()
      finally spark.sparkContext.clearJobGroup()
      require(memory.drained.await(30, TimeUnit.SECONDS), "Spark task metrics did not finish")
      writeResults(out, comparisons, memory)
      Files.writeString(out.resolve("run.txt"), Seq(
        s"created_utc=${Instant.now()}", s"source=${args(0).drop(2)}", s"normalized_rows=${input.count()}",
        s"spark=${spark.version}", s"scala=${util.Properties.versionNumberString}",
        s"java=${sys.props("java.version")}", s"os=${sys.props("os.name")} ${sys.props("os.arch")}",
        s"master=${spark.sparkContext.master}", s"shuffle_partitions=$Partitions", "adaptive_execution=false",
        s"warmups=$warmups", s"repetitions=$repetitions", s"heap_sample_interval_ms=$SampleMs",
        s"max_jvm_heap_bytes=${ManagementFactory.getMemoryMXBean.getHeapMemoryUsage.getMax}",
        s"cms_epsilon=$CmsEpsilon", s"cms_confidence=$CmsConfidence", s"cms_seed=$CmsSeed",
        s"hll_relative_sd=$HllRelativeSD", s"hll_precision=$precision").mkString("", "\n", "\n"))
      println(s"Benchmark results: $out")
    } finally spark.stop()
  }

  private def groupedCmsExact(input: DataFrame): Array[Row] =
    input.groupBy(CmsKeys.map(col): _*).agg(cmsExactCount.alias("estimate")).drop("cms_key").collect()
}
