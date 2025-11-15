import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.mongodb.spark.MongoSpark

object TweetsImporter {

  def main(args: Array[String]): Unit = {

    if (args.length != 1) {
      println("Usage: TweetsImporter <path_to_json_file>")
      System.exit(1)
    }

    val filePath = args(0)

    val spark = SparkSession.builder()
      .appName("BoulderTweetsReader")
      .master("local[*]")
      .config("spark.mongodb.output.uri", "mongodb://127.0.0.1/boulder.tweets")
      .config("spark.sql.legacy.timeParserPolicy", "LEGACY")  // 🔥 مهم جداً
      .getOrCreate()

    import spark.implicits._

    // Load JSON
    val rawDF = spark.read.json(filePath)

    // Parse timestamp
    val dfWithTimestamp = rawDF.withColumn(
      "timestamp",
      to_timestamp($"created_at", "EEE MMM dd HH:mm:ss Z yyyy")
    )

    // Extract coordinates
    val dfWithCoords = dfWithTimestamp
      .withColumn("lon", $"coordinates.coordinates"(0))
      .withColumn("lat", $"coordinates.coordinates"(1))

    // Build GeoJSON location
    val finalDF = dfWithCoords.withColumn(
      "location",
      struct(
        lit("Point").as("type"),
        array($"lon", $"lat").as("coordinates")
      )
    )

    // Write to MongoDB
    MongoSpark.save(finalDF)

    println("✔ Tweets inserted into MongoDB successfully!")

    spark.stop()
  }
}
