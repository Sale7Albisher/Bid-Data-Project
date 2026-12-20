package heatwatch

import java.util.UUID
import heatwatch.analytics.{Alerts, Daily}
import heatwatch.consumer.ComplaintStream
import heatwatch.producer.ComplaintProducer
import heatwatch.storage.MongoStore
import org.apache.spark.sql.SparkSession

object Replay {
  def run(spark: SparkSession, store: MongoStore, rate: Int, limit: Int): Unit = {
    require(rate > 0 && limit > 0, "Rate and limit must be positive")
    val target = ComplaintProducer.count(limit)
    require(target > 0, "No input rows")
    val id = UUID.randomUUID().toString
    val topic = "heatwatch-live-" + id
    val alerts = new Alerts(spark)
    store.begin(id, target, rate)
    try {
      ComplaintProducer.createTopic(topic)
      val query = ComplaintStream.start(spark, topic, id) { (batch, batchId) =>
        val changes = batch.collect().toVector.map { r =>
          Daily(r.getString(0), r.getString(1), r.getLong(2), r.getLong(3))
        }
        if (changes.nonEmpty) {
          val history = store.history(id, changes.map(_.zip).distinct)
          store.save(id, batchId, alerts.update(history, changes))
        }
      }
      def check(): Unit = {
        query.exception.foreach(e => throw e)
        require(query.isActive, "Stream stopped")
      }
      try {
        store.status(id, "streaming")
        ComplaintProducer.replay(topic, rate, target)(() => check(), n => store.sent(id, n))
        store.status(id, "draining")
        query.processAllAvailable()
        check()
        val actual = store.total(id)
        require(actual == target, s"MongoDB contains $actual of $target complaints")
        store.status(id, "completed")
        println(s"Replay complete: $actual / $target")
      } finally if (query.isActive) query.stop()
    } catch {
      case e: Throwable =>
        store.status(id, "failed")
        throw e
    }
  }
}
