name := "RealTimeScala"
version := "1.0.0"
scalaVersion := "2.13.12"

val AkkaVersion = "2.8.5"
val AkkaHttpVersion = "10.5.3"
val SparkVersion = "3.5.0"

libraryDependencies ++= Seq(
  // Akka Streams
  "com.typesafe.akka" %% "akka-actor-typed" % AkkaVersion,
  "com.typesafe.akka" %% "akka-stream" % AkkaVersion,
  "com.typesafe.akka" %% "akka-http" % AkkaHttpVersion,

  // Kafka
  "com.typesafe.akka" %% "akka-stream-kafka" % "4.0.2",
  "org.apache.kafka" % "kafka-clients" % "3.6.1",

  // Spark Structured Streaming
  "org.apache.spark" %% "spark-core" % SparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % SparkVersion % "provided",
  "org.apache.spark" %% "spark-streaming" % SparkVersion % "provided",

  // FS2 (Cats Effect streaming)
  "co.fs2" %% "fs2-core" % "3.9.3",
  "co.fs2" %% "fs2-io" % "3.9.3",

  // Logging
  "ch.qos.logback" % "logback-classic" % "1.4.14"
)

// Merge strategy for fat jar
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", _*) => MergeStrategy.discard
  case _ => MergeStrategy.first
}
