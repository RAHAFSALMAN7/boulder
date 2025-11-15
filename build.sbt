name := "BoulderTweets"

version := "0.1"

scalaVersion := "2.12.15"

// Spark Dependencies
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.4.1",
  "org.apache.spark" %% "spark-sql"  % "3.4.1"
)

// MongoDB Spark Connector
libraryDependencies += "org.mongodb.spark" %% "mongo-spark-connector" % "3.0.1"

// Needed for BSON/ObjectID parsing
libraryDependencies += "org.mongodb" % "mongodb-driver-sync" % "4.3.4"
