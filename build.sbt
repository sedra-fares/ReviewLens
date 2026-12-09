
ThisBuild / scalaVersion := "2.13.18"

name := "reviewlens"

version := "1.0.0"

val sparkNlpArtifact = sys.props.getOrElse("reviewlens.nlp.artifact", "spark-nlp")

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "4.2.0",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
  "org.apache.spark" %% "spark-mllib" % "4.2.0" % Provided,
  "com.johnsnowlabs.nlp" %% sparkNlpArtifact % "7.0.1",
  "org.jsoup" % "jsoup" % "1.24.1",
  "ai.djl.huggingface" % "tokenizers" % "0.34.0",
  "com.microsoft.onnxruntime" % "onnxruntime" % "1.23.0",
  "org.mongodb.scala" %% "mongo-scala-driver" % "5.13.0"
)

// Spark requires parser-combinators 2.x. Spark NLP's transitive Play
// cachecontrol requests 1.x. Keep all other sbt eviction checks active.
libraryDependencySchemes +=
  "org.scala-lang.modules" %% "scala-parser-combinators" % VersionScheme.Always

// Local regression and consumer launchers use the same Java 21 options.
// The test classpath also contains provided Spark MLlib.
lazy val localRunJavaOptions = settingKey[Seq[String]]("Local Spark JVM options")
localRunJavaOptions := Seq(
  "-Xmx3g",
  "--add-modules=jdk.incubator.vector",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  s"-Dlog4j2.configurationFile=${((Test / resourceDirectory).value / "log4j2.xml").toURI}"
)

Compile / run / fork := true
Compile / run / javaOptions := localRunJavaOptions.value
Test / run / fork := true
Test / run / javaOptions := localRunJavaOptions.value
