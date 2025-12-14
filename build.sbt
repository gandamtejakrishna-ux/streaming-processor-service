name := "streaming-processor-service"
version := "0.1.0"
scalaVersion := "2.12.10"

val sparkVersion = "3.2.1"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql" % sparkVersion,
  "org.apache.spark" %% "spark-streaming" % sparkVersion,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  "org.apache.spark" %% "spark-avro" % sparkVersion,

  // Cassandra connector works with Keyspaces
  "com.datastax.spark" %% "spark-cassandra-connector" % "3.0.1",



  // AWS SDK
  "com.amazonaws" % "aws-java-sdk-bundle" % "1.11.1026",

  // MySQL
  "mysql" % "mysql-connector-java" % "8.0.33",

  // Typesafe Config
  "com.typesafe" % "config" % "1.4.2",

  "org.apache.logging.log4j" % "log4j-core" % "2.17.1",
  "org.apache.logging.log4j" % "log4j-api" % "2.17.1",
  "joda-time" % "joda-time" % "2.10.14",

  "org.apache.hadoop" % "hadoop-aws" % "3.3.1",
  "com.amazonaws" % "aws-java-sdk-bundle" % "1.11.1026"
)
