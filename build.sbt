ThisBuild / scalaVersion := "2.13.18"

name := "reviewlens"

version := "1.0.0"

libraryDependencies +=
  "org.apache.spark" %% "spark-sql" % "4.2.0" % "provided"