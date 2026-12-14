package reviewlens.llm

import java.time.Clock
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import org.mongodb.scala._
import reviewlens.llm.LlmModels._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.Using

object OllamaReportEndToEndTest {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private def await[A](work: Future[A]): A = Await.result(work, 150.seconds)

  def main(args: Array[String]): Unit = Using.resource(MongoClient(sys.env("MONGODB_URI"))) { mongo =>
    val source = await(SparkGridFSStatistics.fromEnvironment(mongo, sys.env))
    val scope = ProductScope("B091JB6HQ7")
    val snapshot = source(scope.parentAsin)
    assert(snapshot.statistics.general == ReportStatistics(4, 3, 0))
    assert(snapshot.statistics.features.toMap.apply("speakers") == ReportStatistics(6, 0, 0))
    val selected = Map(scope.parentAsin -> snapshot)
    val feedback = FeedbackRepository.fromEnvironment(mongo)
    val sample = await(feedback.productSample(scope, snapshot, snapshot.feedbackIds))
    assert(sample.exists(_.feature.isDefined) && sample.exists(_.feature.isEmpty))
    val client = new LlmClient(LlmConfig.fromEnvironment())
    require(client.model == LlmConfig.DefaultModel)
    val calls = new AtomicInteger
    val generator = new ReportGenerator(
      (messages, schema) => {
        calls.incrementAndGet()
        val started = System.nanoTime()
        val completed = client.complete(messages, schema)
        println(f"Product report wall=${(System.nanoTime() - started) / 1e9}%.3f s")
        completed.foreach(reply => {
          assert(reply.usage.flatMap(_.totalTokens).exists(_ <= client.contextSize))
          println(reply.content.toPrettyString)
        })
        completed
      }, client.model, ReportGenerator.requestBudget(sys.env), client.contextSize)

    val suffix = UUID.randomUUID().toString
    val reportsName = s"test_product_ollama_reports_$suffix"
    val issuesName = s"test_product_ollama_issues_$suffix"
    val repository = new ReportRepository(mongo, reportsName, issuesName)
    val db = mongo.getDatabase("reviewlens")
    val reports = db.getCollection(reportsName)
    val issues = db.getCollection(issuesName)
    try {
      await(repository.initialize())
      def run() = new LlmReportJob(feedback, repository, generator, selected,
        LlmReportJob.Settings(60, 2), Clock.systemUTC()).runOnce()
      run()
      val saved = await(repository.latestReport(scope)).get
      assert(saved.scope == scope && saved.version == 1 && saved.statistics == snapshot.statistics.total)
      assert(saved.analyzedFeedbackIds == snapshot.feedbackIds)
      assert(saved.submittedFeedbackIds.nonEmpty && saved.submittedFeedbackIds.forall(snapshot.feedbackIds))
      assert(saved.submittedFeedbackIds.size == sample.size)
      val submitted = sample.filter(row => saved.submittedFeedbackIds.contains(row.feedbackId))
      assert(submitted.exists(_.feature.isDefined) && submitted.exists(_.feature.isEmpty))
      assert(await(repository.processedFeedbackIds(scope)) == saved.submittedFeedbackIds.toSet)
      assert(await(repository.existingIssues(scope)).map(_.issue.issueId).toSet == saved.newIssueIds.toSet)
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      val finalJson = mapper.createObjectNode().put("positive_summary", saved.positiveSummary)
        .put("negative_summary", saved.negativeSummary)
      val finalIssues = finalJson.putArray("new_issues")
      val byId = await(repository.existingIssues(scope)).map(_.issue).map(issue => issue.issueId -> issue).toMap
      saved.newIssueIds.map(byId).foreach(issue =>
        finalIssues.addObject().put("name", issue.name).put("description", issue.description))
      val recommendations = finalJson.putArray("recommendations")
      saved.recommendations.foreach(recommendations.add)
      println(s"FINAL PERSISTED REPORT\n${finalJson.toPrettyString}")
      val requests = calls.get()
      run()
      assert(requests >= 2 && calls.get() == requests && await(reports.countDocuments().toFuture()) == 1)
      println(s"PASS local product report requests=${calls.get()} snapshot=${saved.analyzedFeedbackIds.size} submitted=${saved.submittedFeedbackIds.size} statistics=${saved.statistics} new_issues=${saved.newIssueIds.size}")
    } finally {
      try await(reports.drop().toFuture()) finally await(issues.drop().toFuture())
    }
  }
}
