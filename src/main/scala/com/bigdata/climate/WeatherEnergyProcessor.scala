package com.bigdata.climate

import org.apache.spark.sql.{DataFrame, SparkSession, Row}
import org.apache.spark.sql.functions._
import java.time.Instant
import java.net.{HttpURLConnection, URL}
import java.io.OutputStreamWriter
import scala.util.control.NonFatal

/**
 * Spark ETL Processor for the ClimaFlow Project.
 * * This object orchestrates a distributed spatial-temporal join between 
 * meteorological ground-truth and grid telemetry. It is designed to be 
 * schema-agnostic, preserving all ingested metrics for exploratory OLAP 
 * workloads in InfluxDB. 
 * * All Cassandra legacy code has been removed to prioritize the InfluxDB 
 * serving layer used by the Streamlit dashboard.
 */
object WeatherEnergyProcessor {

  def main(args: Array[String]): Unit = {
    // Initialize Spark Session
    val spark = SparkSession.builder()
      .appName("ClimaFlow-FullJoin-Processor")
      .getOrCreate()

    import spark.implicits._

    println("[INFO] Starting ClimaFlow Spark ETL Pipeline (Serving Layer: InfluxDB)...")

    // 1. Load Datasets with Fixed Relative Paths
    val weatherDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/weather.csv")
      .withColumn("timestamp", to_timestamp($"timestamp"))

    val gridDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/grid.csv")
      .withColumn("timestamp", to_timestamp($"timestamp"))

    // 2. Perform Distributed Join
    // Inner join ensures we only serve data points where both dimensions are present.
    val joinedDF = weatherDF.join(gridDF, Seq("timestamp", "zone"), "inner")
      .cache()

    val recordCount = joinedDF.count()
    println(s"[INFO] Spatial-Temporal Join completed. Unified $recordCount records.")

    if (recordCount > 0) {
      // 3. Export to serving layer (InfluxDB)
      // This is the critical step that populates the data source for the Streamlit UI.
      exportToInflux(joinedDF)
      println(s"[SUCCESS] ETL Pipeline finished. Unified data is now queryable in the dashboard.")
    } else {
      println("[WARN] No matching records found. Verify that extract_data.py synchronized the timestamps.")
    }

    spark.stop()
  }

  /**
   * Dynamically maps DataFrame columns to InfluxDB Line Protocol and pushes to the API.
   * * This implementation iterates over partitions to minimize connection overhead.
   * Data is sent via HTTP POST to the InfluxDB v2 /write endpoint.
   * * @param df The joined DataFrame to be exported.
   */
  def exportToInflux(df: DataFrame): Unit = {
    // Connection parameters (consistent with Docker Compose and UI settings)
    val influxUrl = "http://influxdb:8086/api/v2/write?org=climaflow_org&bucket=climaflow&precision=ms"
    val token = "my-super-secret-auth-token"
    
    val columns = df.columns
    val fieldCols = columns.filterNot(c => c == "timestamp" || c == "zone")

    println(s"[INFO] Executing distributed data transmission to InfluxDB...")

    df.foreachPartition { (partition: Iterator[Row]) =>
      // Buffer for batch writing to optimize throughput
      val batchBuffer = new StringBuilder()
      var count = 0
      val batchSize = 500

      partition.foreach { row =>
        try {
          val ts = row.getAs[java.sql.Timestamp]("timestamp")
          if (ts != null) {
            val timestampMs = ts.toInstant.toEpochMilli
            val zone = row.getAs[String]("zone")
            
            // Generate field list, ensuring we skip nulls
            val fields = fieldCols.flatMap { c =>
              val value = row.getAs[Any](c)
              Option(value).map(v => s"$c=$v")
            }.mkString(",")

            if (fields.nonEmpty) {
              // Append Line Protocol: measurement,tag field timestamp
              batchBuffer.append(s"unified_metrics,zone=$zone $fields $timestampMs\n")
              count += 1
              
              // When buffer is full, perform the HTTP POST
              if (count >= batchSize) {
                sendToInflux(influxUrl, token, batchBuffer.toString())
                batchBuffer.clear()
                count = 0
              }
            }
          }
        } catch {
          case NonFatal(e) => println(s"[ERROR] Record formatting error: ${e.getMessage}")
        }
      }

      // Final flush for remaining records in the partition
      if (batchBuffer.nonEmpty) {
        sendToInflux(influxUrl, token, batchBuffer.toString())
      }
    }
  }

  /**
   * Helper method to perform the HTTP POST request to InfluxDB.
   */
  private def sendToInflux(targetUrl: String, token: String, payload: String): Unit = {
    var connection: HttpURLConnection = null
    try {
      val url = new URL(targetUrl)
      connection = url.openConnection().asInstanceOf[HttpURLConnection]
      connection.setRequestMethod("POST")
      connection.setRequestProperty("Authorization", s"Token $token")
      connection.setRequestProperty("Content-Type", "text/plain; charset=utf-8")
      connection.setDoOutput(true)

      val writer = new OutputStreamWriter(connection.getOutputStream, "UTF-8")
      writer.write(payload)
      writer.close()

      val responseCode = connection.getResponseCode
      if (responseCode < 200 || responseCode >= 300) {
        println(s"[ERROR] InfluxDB rejection: HTTP $responseCode")
      }
    } catch {
      case NonFatal(e) => println(s"[ERROR] Network failure to InfluxDB: ${e.getMessage}")
    } finally {
      if (connection != null) connection.disconnect()
    }
  }
}
