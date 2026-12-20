package heatwatch.producer

import heatwatch.config.Settings
import java.util.Properties
import org.apache.kafka.clients.admin.{AdminClient, NewTopic}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.bson.Document
import scala.io.Source

object ComplaintProducer {
  private def properties(): Properties = {
    val p = new Properties
    p.put("bootstrap.servers", Settings.broker)
    p
  }

  def createTopic(topic: String): Unit = {
    val admin = AdminClient.create(properties())
    try admin.createTopics(java.util.Collections.singletonList(
      new NewTopic(topic, 1, 1.toShort))).all().get()
    finally admin.close()
  }

  // Input is the normalized export with four comma-free fields.
  private def read[A](limit: Int)(use: Iterator[String] => A): A = {
    val file = Source.fromFile(Settings.input, "UTF-8")
    try {
      val lines = file.getLines()
      require(lines.next().trim == "id,created,zip,address", "Check source header")
      use(lines.take(limit))
    } finally file.close()
  }

  def count(limit: Int): Int = read(limit)(_.size)

  def replay(topic: String, rate: Int, target: Int)
            (checkConsumer: () => Unit, progress: Int => Unit): Unit = {
    val props = properties()
    for (key <- Seq("key", "value"))
      props.put(key + ".serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("acks", "all")
    val producer = new KafkaProducer[String, String](props)
    try read(target) { lines =>
      var sent = 0
      lines.grouped(rate).foreach { group =>
        checkConsumer()
        val futures = group.map { row =>
          val Array(id, created, zip, address) = row.split(",", -1)
          val event = new Document("id", id).append("created", created)
            .append("zip", zip).append("address", address)
          producer.send(new ProducerRecord[String, String](topic, id, event.toJson))
        }
        futures.foreach(_.get())
        sent += group.size
        progress(sent)
        if (sent < target) Thread.sleep(1000)
      }
    } finally producer.close()
  }
}
