package com.energy

import com.typesafe.config.ConfigFactory

object CassandraConfig {
  private val cfg = ConfigFactory.load()

  val localDC = cfg.getString("cassandra.local_dc")

  val host: String = cfg.getString("cassandra.host")
  val port: Int = cfg.getInt("cassandra.port")
  val user: String = cfg.getString("cassandra.username")
  val pass: String = cfg.getString("cassandra.password")

  val truststorePath: String = cfg.getString("cassandra.truststore.path")
  val truststorePass: String = cfg.getString("cassandra.truststore.password")
}
