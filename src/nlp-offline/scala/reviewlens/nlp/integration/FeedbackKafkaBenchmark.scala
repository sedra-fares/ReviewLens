package reviewlens.nlp.integration

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.{Properties, UUID}
import java.util.concurrent.{TimeUnit, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.AtomicInteger
import com.sun.jna.{Memory, NativeLibrary}
import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import reviewlens.nlp.FeedbackPipeline
import reviewlens.streaming.{KafkaStreamConsumer, ReviewSchema}
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

/** Offline Kafka replay of the 300-review cohort using the finalized NLP path.
  * Offered throughput counts producer acknowledgements per second. Completed
  * throughput counts reviews committed inside the measured window. Their cumulative
  * difference is backlog. Latency runs from Kafka timestamp to local sink commit.
  */
object FeedbackKafkaBenchmark {
  private val output = Paths.get(sys.env.getOrElse("REVIEWLENS_BENCHMARK_OUTPUT",
    "artifacts/nlp_evaluation/final_nlp_integration"))
  private val cohort = sys.env.getOrElse("REVIEWLENS_BENCHMARK_COHORT",
    "artifacts/nlp_evaluation/final_absa_comparison/evaluation_reviews.csv")
  final case class Timing(scenario: String, producer_rate: Int, batch_id: Long, elapsed_seconds: Double,
      batch_ms: Double, t5_seconds: Double, distilbert_seconds: Double, batch_completed: Int,
      t5_scored: Int, fallback_called: Int, fallback_scored: Int, total_completed: Int, offered: Int,
      backlog: Int, t5_failures: Int, fallback_failures: Int, changed_repeated_predictions: Int,
      p50_event_ms: Long, p95_event_ms: Long, heap_bytes: Long, rss_bytes: Option[Long], cpu_seconds: Double)
  final case class Summary(scenario: String, topic: String, requested_rate: Int, warmup_seconds: Int,
      measured_seconds: Int, acknowledged: Int, incoming_per_second: Double, completed: Int,
      completed_per_second: Double, t5_scored: Int, fallback_called: Int, fallback_scored: Int,
      t5_per_second_while_running: Double, fallback_per_second_while_running: Double, peak_backlog: Int,
      final_backlog: Int, first_half_backlog: Int, p50_event_ms: Long, p95_event_ms: Long,
      median_batch_ms: Double, p95_batch_ms: Double, cpu_percent_one_core: Double, max_heap_bytes: Long,
      peak_sampled_rss_bytes: Option[Long], model_load_seconds: Double, failed_batches: Int,
      t5_failures: Int, fallback_failures: Int, changed_repeated_predictions: Int, stable: Boolean)

  private def archived(spark: SparkSession): DataFrame = spark.read.option("header",true).option("multiLine",true)
    .option("escape","\"").csv(cohort)

  def main(args: Array[String]): Unit = {
    // A short run checks that the harness can send, infer and write. Use the sustained
    // trial and confirmation durations in the performance guide for capacity claims.
    val duration = args.headOption.fold(300)(_.toInt)
    val rates = args.lift(1).fold(Vector(3,5,7,10))(_.split(",").map(_.toInt).toVector)
    val confirmation = args.lift(2).fold(600)(_.toInt)
    require(duration>0 && rates.nonEmpty && rates.forall(_>0) && confirmation>=0)
    Files.createDirectories(output)
    val spark = SparkSession.builder.appName("ReviewLens Kafka NLP benchmark").master("local[2]")
      .config("spark.ui.enabled","false").config("spark.driver.host","127.0.0.1")
      .config("spark.driver.bindAddress","127.0.0.1").config("spark.sql.shuffle.partitions",2)
      .config("spark.sql.session.timeZone","UTC").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try {
      import spark.implicits._
      val frame = archived(spark)
      val original = ReviewSchema.schema.fields.toVector.map(f => col(f.name).cast(f.dataType).as(f.name))
      val source = frame.orderBy("review_id").select(original:_*).toJSON.collect().toVector
      require(source.size==300)
      val broker = sys.env.get("REVIEWLENS_KAFKA_BOOTSTRAP").orElse(sys.env.get("KAFKA_BOOTSTRAP_SERVERS"))
        .getOrElse("127.0.0.1:9092")
      val settings = FeedbackPipeline.fromEnvironment()
      val started = System.nanoTime()
      Using.resource(FeedbackPipeline.open(spark,settings)) { pipeline =>
        val load = (System.nanoTime()-started)/1e9
        val props = new Properties()
        props.put("bootstrap.servers",broker)
        props.put("key.serializer","org.apache.kafka.common.serialization.StringSerializer")
        props.put("value.serializer","org.apache.kafka.common.serialization.StringSerializer")
        props.put("acks","all")
        val all = scala.collection.mutable.ArrayBuffer.empty[Summary]
        Using.resources(Admin.create(props), new KafkaProducer[String,String](props)) { (admin,producer) =>
          def trial(name: String, rate: Int, length: Int): Summary = {
            val result = run(spark,pipeline,admin,producer,broker,source,name,rate,length,load)
            all += result
            writeCsv(output,"streaming_summary",all.toVector.toDF())
            println(s"PASS $name offered ${result.acknowledged}, completed ${result.completed}, backlog ${result.final_backlog}, stable=${result.stable}")
            result
          }
          val finalRuns = rates.map(rate => trial("final",rate,duration))
          val extra = if (rates == Vector(3,5,7,10) && finalRuns.forall(_.stable))
            Vector(trial("final",15,duration)) else Vector.empty
          if (confirmation>0) (finalRuns++extra).filter(_.stable).sortBy(_.requested_rate).lastOption
            .foreach(run => trial("confirmation",run.requested_rate,confirmation))
        }
      }
    } finally spark.stop()
  }

  private def run(spark: SparkSession, pipeline: FeedbackPipeline, admin: Admin, producer: KafkaProducer[String,String],
      broker: String, data: Vector[String], name: String, rate: Int, duration: Int, load: Double): Summary = {
    import spark.implicits._
    val topic = s"reviews_nlp_bench_${name}_${rate}_${UUID.randomUUID().toString.take(8)}"
    admin.createTopics(Vector(new NewTopic(topic,1,1.toShort)).asJava).all().get(30,TimeUnit.SECONDS)
    val root = Files.createTempDirectory("reviewlens-kafka-nlp")
    val sink = Files.createDirectory(root.resolve("sink"))
    val acknowledged = new AtomicInteger
    val measuredStart = new java.util.concurrent.atomic.AtomicLong(Long.MaxValue)
    val measuredEnd = new java.util.concurrent.atomic.AtomicLong(Long.MaxValue)
    val warmCompleted = new AtomicInteger
    val timings = new ConcurrentLinkedQueue[Timing]()
    val samples = new ConcurrentLinkedQueue[java.lang.Long]()
    val signatures = scala.collection.mutable.Map.empty[String,Vector[(String,String)]]
    val cpu = ManagementFactory.getOperatingSystemMXBean.asInstanceOf[com.sun.management.OperatingSystemMXBean]
    val memory = ManagementFactory.getMemoryMXBean
    val query = KafkaStreamConsumer.reviews(spark,broker,topic,"earliest",pipeline.settings.maxBatchRows)
      .writeStream.option("checkpointLocation",root.resolve("checkpoint").toString)
      .trigger(Trigger.ProcessingTime("1 second")).foreachBatch { (batch: DataFrame, id: Long) =>
        val start = System.nanoTime()
        val cpuStart = cpu.getProcessCpuTime
        var recordCount = 0
        var t5Scored = 0
        var t5Failures = 0
        var fallbackCalled = 0
        var fallbackScored = 0
        var fallbackFailures = 0
        var t5Seconds = 0.0
        var fallbackSeconds = 0.0
        val arrivals = Vector.newBuilder[Long]
        val predictions = Vector.newBuilder[(String, Vector[(String, String)])]
        val chunks = pipeline.processChunks(batch).map { chunk =>
          recordCount += chunk.records.size
          t5Seconds += chunk.t5Seconds
          fallbackSeconds += chunk.fallbackSeconds
          fallbackCalled += chunk.fallbackRows
          arrivals ++= chunk.arrivals
          chunk.records.foreach { row =>
            if (row.t5_status != "empty_text" && row.t5_status != "inference_failure") t5Scored += 1
            if (row.t5_status == "inference_failure") t5Failures += 1
            if (row.fallback_status == "scored") fallbackScored += 1
            if (row.fallback_status == "inference_failure") fallbackFailures += 1
            predictions += row.review.review_id -> row.feedback.map(x => x.feedback_id -> x.sentiment).toVector.sorted
          }
          chunk.records
        }.filter(_.nonEmpty).buffered
        if (chunks.hasNext) {
          KafkaStreamConsumer.writeLocalBatch(spark, sink, id, chunks)
          val batchArrivals = arrivals.result()
          val finished = System.currentTimeMillis()
          val windowStart = measuredStart.get()
          val windowEnd = measuredEnd.get()
          // Take measurements only for batches whose arrivals and sink commit
          // fit inside the measured window. Warm-up and unfinished work stay out.
          val during = batchArrivals.nonEmpty && batchArrivals.forall(t => t >= windowStart && t < windowEnd)
          if (during && finished < windowEnd) {
            val elapsed = (finished-windowStart)/1000.0
            val latencies = batchArrivals.map(t => math.max(0L,finished-t)).sorted
            latencies.foreach(t => samples.add(Long.box(t)))
            val changed = predictions.result().count { case (reviewId, current) =>
              signatures.put(reviewId, current).exists(_ != current)
            }
            val prior = Option(timings.toArray.lastOption.orNull).fold(0)(_.asInstanceOf[Timing].total_completed)
            val completed = prior + recordCount
            val offered = acknowledged.get()
            timings.add(Timing(name,rate,id,elapsed,(System.nanoTime()-start)/1e6,t5Seconds,fallbackSeconds,
              recordCount,t5Scored,fallbackCalled,fallbackScored,completed,offered,
              offered-completed,t5Failures,fallbackFailures,changed,
              percentile(latencies,.50),percentile(latencies,.95),memory.getHeapMemoryUsage.getUsed,
              processRss(),(cpu.getProcessCpuTime-cpuStart)/1e9))
            if (id % 20 == 0) println(s"$name @ $rate/s: offered=$offered completed=$completed")
          } else if (batchArrivals.forall(_ < windowStart)) warmCompleted.addAndGet(recordCount)
        }
        ()
      }.start()

    def send(pace: Int, seconds: Int, count: Boolean): Unit = {
      val base = System.nanoTime()
      (0 until pace*seconds).foreach { i =>
        val delay = base + i * 1000000000L / pace - System.nanoTime()
        if (delay>0) TimeUnit.NANOSECONDS.sleep(delay)
        val result = producer.send(new ProducerRecord[String,String](topic,s"${if(count) "measure" else "warm"}-$i",data(i%data.size)))
        result.get(10,TimeUnit.SECONDS)
        if (count) acknowledged.incrementAndGet()
      }
      val remaining = base+seconds*1000000000L-System.nanoTime()
      if (remaining>0) TimeUnit.NANOSECONDS.sleep(remaining)
    }

    try {
      val warmSeconds=15
      send(2,warmSeconds,count=false)
      val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(120)
      while (warmCompleted.get()<warmSeconds*2 && query.isActive && System.nanoTime()<deadline) Thread.sleep(150)
      require(warmCompleted.get()==warmSeconds*2 && query.isActive,query.exception.fold("Kafka warm-up incomplete")(_.getMessage))
      val begin = System.currentTimeMillis()
      measuredEnd.set(begin+1000L*duration)
      measuredStart.set(begin)
      send(rate,duration,count=true)
      val failed = query.exception.size
      query.stop()
      val rows = timings.iterator().asScala.toVector
      require(rows.nonEmpty, s"No completed batches for $topic")
      writeCsv(output,s"stream_${name}_${rate}_${duration}",rows.toDF())
      val elapsed = duration.toDouble
      val arrivals = acknowledged.get()
      val finished = rows.last.total_completed
      val halfway = rows.find(_.elapsed_seconds >= elapsed/2).getOrElse(rows.last)
      val backlog = arrivals-finished
      val stable = backlog <= rate*2 && backlog-halfway.backlog <= rate*2 && failed==0
      def throughput(count: Int, seconds: Double): Double = if (seconds == 0) 0 else count/seconds
      val latencies = samples.iterator().asScala.map(_.longValue()).toVector.sorted
      val rss = rows.flatMap(_.rss_bytes).maxOption
      val batchMs = rows.map(_.batch_ms).sorted
      Summary(name,topic,rate,warmSeconds,duration,arrivals,arrivals/elapsed,finished,finished/elapsed,
        rows.map(_.t5_scored).sum,rows.map(_.fallback_called).sum,rows.map(_.fallback_scored).sum,
        throughput(rows.map(_.t5_scored).sum,rows.map(_.t5_seconds).sum),
        throughput(rows.map(_.fallback_scored).sum,rows.map(_.distilbert_seconds).sum),rows.map(_.backlog).max.max(backlog),
        backlog,halfway.backlog,percentile(latencies,.50),percentile(latencies,.95),percentile(batchMs,.50),
        percentile(batchMs,.95),rows.map(_.cpu_seconds).sum/elapsed*100,rows.map(_.heap_bytes).max,rss,load,failed,
        rows.map(_.t5_failures).sum,rows.map(_.fallback_failures).sum,rows.map(_.changed_repeated_predictions).sum,stable)
    } finally {
      if (query.isActive) query.stop()
      Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists))
    }
  }

  private def writeCsv(directory: Path, name: String, data: DataFrame): Unit = {
    val writer = Files.newBufferedWriter(directory.resolve(s"$name.csv"), UTF_8)
    def write(values: Seq[Any]): Unit = {
      writer.write(values.map(value => "\"" + Option(value).fold("")(_.toString).replace("\"", "\"\"") + "\"").mkString(","))
      writer.newLine()
    }
    try {
      write(data.columns.toIndexedSeq)
      val rows = data.toLocalIterator()
      while (rows.hasNext) write(rows.next().toSeq)
    } finally writer.close()
  }

  private def processRss(): Option[Long] =
    if (System.getProperty("os.name") != "Mac OS X") None
    else Try(Using.resource(new Memory(512)) { memory =>
      // Darwin proc_taskinfo starts with virtual size and resident size, both uint64_t.
      val call = NativeLibrary.getInstance("proc").getFunction("proc_pidinfo")
      val bytes = call.invokeInt(Array[AnyRef](Int.box(ProcessHandle.current.pid.toInt),
        Int.box(4), Long.box(0L), memory, Int.box(96)))
      require(bytes >= 16)
      memory.getLong(8)
    }).toOption.filter(_ > 0)

  private def percentile[A](sorted: Vector[A], q: Double): A = sorted(math.ceil(q*sorted.size).toInt-1)
}
