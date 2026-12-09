ThisBuild / scalaVersion := "2.13.18"

name := "reviewlens"
version := "1.0.0"

val sparkVersion = "4.2.0"
val sparkNlpArtifact = sys.props.getOrElse("reviewlens.nlp.artifact", "spark-nlp")

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  "org.apache.spark" %% "spark-mllib" % sparkVersion % Provided,
  "com.johnsnowlabs.nlp" %% sparkNlpArtifact % "7.0.1",
  "org.jsoup" % "jsoup" % "1.24.1",
  "ai.djl.huggingface" % "tokenizers" % "0.34.0"
)

// Spark requires parser-combinators 2.x. Spark NLP's transitive Play
// cachecontrol requests 1.x. Keep all other sbt eviction checks active.
libraryDependencySchemes +=
  "org.scala-lang.modules" %% "scala-parser-combinators" % VersionScheme.Always

// Run the local probe in a separate JVM with Spark's provided dependencies
// available on the test classpath. spark-submit still supplies Spark at deployment.
Test / run / fork := true
Test / run / javaOptions ++= Seq(
  "-Xmx3g",
  "--add-modules=jdk.incubator.vector",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  s"-Dlog4j2.configurationFile=${((Test / resourceDirectory).value / "log4j2.xml").toURI}"
)
