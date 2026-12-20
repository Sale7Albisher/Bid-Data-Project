package heatwatch.config

import org.apache.spark.sql.SparkSession

object Settings {
  val broker = sys.env.getOrElse("KAFKA_BROKER", "localhost:9092")
  val mongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")
  val input = "data/heat_history.csv"

  def session(name: String): SparkSession = {
    val spark = SparkSession.builder().master("local[2]").appName(name)
      // NYC input contains local clock values without offsets. Use a neutral
      // timeline so midnight windows always track the date in the input.
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.adaptive.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
