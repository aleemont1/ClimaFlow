/**
 * ClimaFlow Build Configuration
 * Defines the project metadata and exact dependency versions required 
 * for the Spark and InfluxDB integration.
 */
name := "ClimaFlow"
version := "1.0.0"

// Must strictly match the Scala version of the apache/spark:3.5.1 Docker image
scalaVersion := "2.12.18"

val sparkVersion = "3.5.1"

libraryDependencies ++= Seq(
  // Spark SQL engine (provided by the Docker container)
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  
  // Official InfluxDB Java Client for time-series database writes
  "com.influxdb" % "influxdb-client-java" % "6.10.0"
)

// Strategy for resolving file conflicts when building the Fat JAR
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", _*) => MergeStrategy.discard
  case _                        => MergeStrategy.first
}