package reviewlens.nlp.integration

import org.apache.spark.sql.SparkSession

/** Shared Spark settings for local evidence regeneration and benchmark replay.
  * Bind locally for a repeatable test setup and use UTC for review timestamps.
  */
private[integration] object OfflineSparkSession {
  def open(app: String): SparkSession = {
    val spark = SparkSession.builder.appName(app).master("local[2]")
      .config("spark.ui.enabled","false").config("spark.driver.host","127.0.0.1")
      .config("spark.driver.bindAddress","127.0.0.1").config("spark.sql.shuffle.partitions",2)
      .config("spark.sql.session.timeZone","UTC").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark
  }
}
