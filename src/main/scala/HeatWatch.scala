import heatwatch.Replay
import heatwatch.analytics.Accuracy
import heatwatch.config.Settings
import heatwatch.storage.MongoStore

object HeatWatch {
  def main(args: Array[String]): Unit = {
    val spark = Settings.session("HeatWatch")
    try {
      val store = new MongoStore
      try args.headOption.getOrElse("live") match {
        case "live" =>
          val rate = args.lift(1).map(_.toInt).getOrElse(250)
          val limit = args.lift(2).map(_.toInt).getOrElse(Int.MaxValue)
          Replay.run(spark, store, rate, limit)
        case "accuracy" => Accuracy.run(spark, store)
        case _ => sys.error("Use live [rate] [limit] or accuracy")
      } finally store.close()
    } finally spark.stop()
  }
}
