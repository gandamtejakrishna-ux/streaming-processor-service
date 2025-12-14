//package com.energy
//
//import com.typesafe.config.Config
//import org.apache.spark.sql.{DataFrame}
//import org.apache.spark.sql.functions._
//
//object CassandraWriter {
//
//  def write(df: DataFrame, config: Config): Unit = {
//
//    val keyspace = config.getString("cassandra.keyspace")
//    val table    = config.getString("cassandra.table")
//
//    val cassDF = df
//      .withColumn("ts", col("timestamp").cast("timestamp"))
//      .select(
//        col("household_id").cast("bigint"),
//        col("reading_id"),
//        col("ts"),
//        col("consumption_kwh"),
//        col("voltage"),
//        col("device_status"),
//        col("ingest_ts").alias("ingestion_ts"),
//        col("is_spike"),
//        col("is_drop"),
//        col("meter_id")
//      )
//
//    cassDF.write
//      .format("org.apache.spark.sql.cassandra")
//      .option("keyspace", keyspace)
//      .option("table", table)
//      .mode("append")
//      .save()
//  }
//}
//package com.energy
//
//import com.typesafe.config.Config
//import org.apache.spark.sql.DataFrame
//import org.apache.spark.sql.functions._
//
//object CassandraWriter {
//
//  def write(df: DataFrame, config: Config): Unit = {
//
//    val keyspace = config.getString("cassandra.keyspace")
//    val table    = config.getString("cassandra.table")
//
//    val cassDF = df
//      .withColumn("ts", col("timestamp").cast("timestamp"))
//      .select(
//        col("household_id").cast("bigint"),
//        col("reading_id"),
//        col("ts"),
//        col("consumption_kwh"),
//        col("voltage"),
//        col("device_status"),
//        col("ingest_ts").alias("ingestion_ts"),
//        col("is_spike"),
//        col("is_drop"),
//        col("meter_id")
//      )
//
//    // ✔ No schema verification (fully Keyspaces-safe)
//    cassDF.write
//      .format("org.apache.spark.sql.cassandra")
//      .option("keyspace", keyspace)
//      .option("table", table)
//      .mode("append")
//      .save()
//  }
//}
package com.energy

import org.apache.spark.sql.{DataFrame, Row}
import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.PreparedStatement
import com.datastax.oss.driver.api.core.cql.BoundStatement
import com.datastax.oss.driver.api.core.ConsistencyLevel
import java.net.InetSocketAddress
import java.time.Instant

object CassandraWriter {

  @transient private lazy val session: CqlSession = {
    println(s"🔥 Creating Cassandra session ONCE per executor (host=${CassandraConfig.host}, port=${CassandraConfig.port})")
    CqlSession.builder()
      .addContactPoint(new InetSocketAddress(CassandraConfig.host, CassandraConfig.port))
      .withAuthCredentials(CassandraConfig.user, CassandraConfig.pass)
      .withSslContext(SslUtils.createSslContext(CassandraConfig.truststorePath, CassandraConfig.truststorePass))
      .withLocalDatacenter(CassandraConfig.localDC)
      .build()
  }

  @transient private lazy val preparedStmt: PreparedStatement = {
    println("🔥 Preparing INSERT for latest reading per household")
    session.prepare(
      """
      INSERT INTO energy_grid.meter_readings_by_household (
        household_id, ts, meter_id, consumption_kwh, voltage,
        device_status, is_spike, is_drop, ingestion_ts
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    )
  }

  private def execAsyncWithRetry(bs: BoundStatement, retries: Int = 2): Unit = {
    import java.util.concurrent.CompletionStage
    def attempt(remaining: Int): Unit = {
      try {
        val cs: CompletionStage[_] = session.executeAsync(bs)
        cs.whenComplete { (rs, err) =>
          if (err != null) {
            if (remaining > 0) {
              Thread.sleep(100)
              attempt(remaining - 1)
            } else {
              System.err.println(s"[CassandraWriter] final write failure: ${err.getMessage}")
            }
          }
        }
      } catch {
        case t: Throwable =>
          if (remaining > 0) {
            Thread.sleep(100)
            attempt(remaining - 1)
          } else {
            System.err.println(s"[CassandraWriter] executeAsync error: ${t.getMessage}")
          }
      }
    }
    attempt(retries)
  }

  def write(df: DataFrame): Unit = {
    // Do NOT call df.count(), do not repartition by high-card column here.
    df.rdd.foreachPartition { rowsIter =>
      rowsIter.foreach { r: Row =>
        val bs = preparedStmt.bind(
          r.getAs[Long]("household_id"): java.lang.Long,
          Instant.ofEpochMilli(r.getAs[Long]("timestamp")),               // ts
          r.getAs[String]("meter_id"),
          r.getAs[Double]("consumption_kwh"): java.lang.Double,
          r.getAs[Double]("voltage"): java.lang.Double,
          r.getAs[String]("device_status"),
          r.getAs[Boolean]("is_spike"): java.lang.Boolean,
          r.getAs[Boolean]("is_drop"): java.lang.Boolean,
          r.getAs[java.sql.Timestamp]("ingest_ts").toInstant              // ingestion_ts
        ).setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM)


        execAsyncWithRetry(bs, retries = 2)
      }
    }
  }
}







