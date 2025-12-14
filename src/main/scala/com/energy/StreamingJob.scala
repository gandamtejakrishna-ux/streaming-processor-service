package com.energy

import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

import java.net.InetSocketAddress

object StreamingJob {

  def main(args: Array[String]): Unit = {

    val config = ConfigFactory.load()

        // ---------- Cassandra config ----------
        val cassHost = config.getString("cassandra.host")
        val cassPort = config.getInt("cassandra.port")
        val cassUser = config.getString("cassandra.username")
        val cassPass = config.getString("cassandra.password")
        val trustPath = config.getString("cassandra.truststore.path")
        val trustPass = config.getString("cassandra.truststore.password")
        val localDC = config.getString("cassandra.local_dc")

    // ---------- S3 / app config ----------
    val s3Output = config.getString("app.outputDir")
    val checkpoint = config.getString("app.checkpointDir")
    val s3Key = config.getString("app.access_key")
    val s3Secret = config.getString("app.secret_key")

    // ---------- Spark session ----------
    val spark = SparkSession.builder()
      .appName("SmartEnergy-StreamingProcessor")
      // remove .master in production; for local dev use local[*]
      .master(config.getString("spark.master"))
      .config("spark.sql.shuffle.partitions", config.getString("spark.sql.shuffle.partitions"))
      .config("spark.streaming.stopGracefullyOnShutdown", "true")
      // Loading cassandra
    .config("spark.cassandra.connection.host", cassHost)
    .config("spark.cassandra.connection.port", cassPort.toString)
    .config("spark.cassandra.auth.username", cassUser)
    .config("spark.cassandra.auth.password", cassPass)
      // S3 minimal config
      .config("spark.hadoop.fs.s3a.access.key", s3Key)
      .config("spark.hadoop.fs.s3a.secret.key", s3Secret)
      .config("spark.hadoop.fs.s3a.endpoint", config.getString("app.endpoint"))
      .config("spark.hadoop.fs.s3a.region", config.getString("app.region"))
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
      .getOrCreate()

    import spark.implicits._

    // ---------- Kafka input ----------
    val kafkaBootstrap = config.getString("kafka.bootstrap.servers")
    val kafkaTopic = config.getString("kafka.topic")
    val kafkaStartingOffsets = config.getString("kafka.startingOffsets") // "latest" or JSON

    val jsonSchema = new StructType()
      .add("meter_id", StringType)
      .add("household_id", LongType)
      .add("consumption_kwh", DoubleType)
      .add("voltage", DoubleType)
      .add("device_status", StringType)
      .add("timestamp", LongType)
      .add("producer_ts", LongType)
      .add("trace_id", StringType)

    // Read stream *with* Kafka client options applied here
    val rawKafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("subscribe", kafkaTopic)
      .option("startingOffsets", kafkaStartingOffsets)
      .option("failOnDataLoss", "false")
      .option("fetch.max.wait.ms", "200")              // return data quickly
      //.option("request.timeout.ms", "20000")           // fail fast if Kafka slow
      .option("session.timeout.ms", "10000")           // 10s heartbeat
      .option("max.poll.interval.ms", "30000")         // 30s max processing time

      // Control micro-batch size
      .option("maxOffsetsPerTrigger", "5000")          // To prevent huge batches
      .load()

    // UDF decode (Avro decode assumed)
    val decodeUDF = org.apache.spark.sql.functions.udf((b: Array[Byte]) =>
      try AvroDecoder.decode(b) catch { case _: Throwable => null }
    )
val decoded = rawKafkaDF
  .withColumn("json", decodeUDF(col("value")))
  .filter(col("json").isNotNull) // <-- protects pipeline
  .selectExpr("cast(json as string) as json_str")
  .select(from_json(col("json_str"), jsonSchema).alias("data"))
  .select("data.*")

    val finalDF = decoded
      .withColumn(
        "event_time",
        to_timestamp(from_unixtime(col("timestamp") / 1000))
      )
      .withWatermark("event_time", "2 minutes")
      .withColumn("ingest_ts", current_timestamp())
      .withColumn("is_spike", col("consumption_kwh") > 2.5)
      .withColumn("is_drop", col("consumption_kwh") < 0.2)


    val cleanDF = finalDF.select(
      "household_id",
      "meter_id",
      "consumption_kwh",
      "voltage",
      "device_status",
      "timestamp",
      "ingest_ts",
      "is_spike",
      "is_drop"
    )

    // ---------- Unified sink: Cassandra + S3 (no MySQL) ----------
    val unified = cleanDF.writeStream
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        if (batch.isEmpty) {
          println(s"Skipping empty batch $batchId")
          return
        }

        println(s"=== Processing batch $batchId ===")
        val batchStart = System.currentTimeMillis()

        val latestPerHousehold = batch
          .withColumn(
            "rn",
            row_number().over(
              Window.partitionBy("household_id").orderBy(col("timestamp").desc)
            )
          )
          .filter(col("rn") === 1)
          .drop("rn")

        CassandraWriter.write(latestPerHousehold)
        println(s"✓ Cassandra UPSERT done for batch $batchId")

        // 2) Write to S3 Parquet partitioned (append)
        if (!batch.isEmpty) {
        val enriched = batch
          .withColumn(
            "date",
            date_format(from_unixtime(col("timestamp") / 1000), "yyyy-MM-dd")
          )
          .withColumn(
            "hour",
            date_format(from_unixtime(col("timestamp") / 1000), "HH")
          )
          .coalesce(2)
          println("CAME HERE")
        // Use DataFrameWriter (this is executed on driver but writes are distributed)
        try {

 // 👈 critical for S3 speed

            enriched.write
              .mode("append")
              .partitionBy("date", "hour")
              .option("compression", "snappy")
              .parquet(s3Output)

            println(s"✓ S3 Parquet write done for batch $batchId")

        } catch {
          case e: Throwable =>
            println(s"[ERROR] S3 write failed on batch $batchId : ${e.getMessage}")
        } }
        val batchEnd = System.currentTimeMillis()
        println(s"⏱ Batch $batchId took ${batchEnd - batchStart} ms")
        println(s"✔ Batch $batchId completed")
      }
      .outputMode("append")
      .option("checkpointLocation", config.getString("app.checkpointDir"))
      .trigger(Trigger.ProcessingTime(config.getString("app.trigger")))
      .start()

    spark.streams.awaitAnyTermination()
  }
}
