import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.mongodb.spark._
import com.mongodb.spark.config._

object WordFreqCalculator {

  def main(args: Array[String]): Unit = {

    if (args.length != 6) {
      println("Usage: WordFreqCalculator <word> <radius_meters> <lon> <lat> <start_epoch> <end_epoch>")
      System.exit(1)
    }

    val word = args(0).toLowerCase
    val radius = args(1).toDouble
    val centerLon = args(2).toDouble
    val centerLat = args(3).toDouble
    val startEpoch = args(4).toLong
    val endEpoch = args(5).toLong

    val spark = SparkSession.builder()
      .appName("WordFreqCalculator")
      .master("local[*]")
      .config("spark.mongodb.input.uri", "mongodb://127.0.0.1/boulder.tweets")
      .getOrCreate()

    import spark.implicits._

    // Load MongoDB tweets
    val df = MongoSpark.load(spark)

    // Convert timestamp to long for comparison
    val df2 = df
      .withColumn("ts", unix_timestamp($"timestamp"))
      .filter($"ts" >= startEpoch && $"ts" <= endEpoch)

    // Filter word inside text
    val df3 = df2.filter(lower($"text").contains(word))

    // Haversine distance UDF
    val haversine = udf((lon: Double, lat: Double) => {
      val R = 6371000.0
      val dLat = math.toRadians(lat - centerLat)
      val dLon = math.toRadians(lon - centerLon)
      val a = math.sin(dLat / 2) * math.sin(dLat / 2) +
        math.cos(math.toRadians(centerLat)) *
          math.cos(math.toRadians(lat)) *
          math.sin(dLon / 2) * math.sin(dLon / 2)
      val c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
      R * c
    })

    // Filter geo distance
    val df4 = df3.withColumn("distance", haversine($"coordinates.coordinates"(0), $"coordinates.coordinates"(1)))
      .filter($"distance" <= radius)

    val count = df4.count()

    println(s"Frequency of '$word' within $radius meters = $count")

    spark.stop()
  }
}
