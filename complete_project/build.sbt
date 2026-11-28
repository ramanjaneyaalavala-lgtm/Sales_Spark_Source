ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "1.0.0"

name := "sales-spark-project"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.7" % "provided",
  "org.apache.spark" %% "spark-sql" % "3.5.7" % "provided"
)

Compile / mainClass := Some("SalesAnalysis")
