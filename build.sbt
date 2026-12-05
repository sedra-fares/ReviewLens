
ThisBuild / scalaVersion := "2.13.18"

name := "reviewlens"

version := "1.0.0"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "4.2.0",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
  "org.mongodb.scala" %% "mongo-scala-driver" % "5.13.0"
)
