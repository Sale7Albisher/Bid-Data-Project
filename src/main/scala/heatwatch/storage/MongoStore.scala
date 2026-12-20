package heatwatch.storage

import com.mongodb.client.MongoClients
import com.mongodb.client.model.{Indexes, ReplaceOneModel, ReplaceOptions, Updates, WriteModel}
import heatwatch.analytics.{Daily, Result}
import com.mongodb.client.model.{Filters, Projections}
import heatwatch.config.Settings
import org.bson.Document
import scala.collection.JavaConverters._

final class MongoStore extends AutoCloseable {
  private val client = MongoClients.create(Settings.mongoUri)
  private val db = client.getDatabase("heatwatch")
  private val runs = db.getCollection("live_runs")
  private val daily = db.getCollection("live_daily")
  private val upsert = new ReplaceOptions().upsert(true)

  def begin(id: String, target: Int, rate: Int): Unit = {
    daily.createIndex(Indexes.ascending("run_id", "day", "zip"))
    daily.createIndex(Indexes.ascending("run_id", "zip", "day"))
    runs.insertOne(new Document("_id", id).append("started_ms", Long.box(System.currentTimeMillis()))
      .append("target", Int.box(target)).append("rate", Int.box(rate))
      .append("sent", Int.box(0)).append("status", "starting"))
  }

  def status(id: String, state: String): Unit =
    runs.updateOne(new Document("_id", id), Updates.set("status", state))

  def sent(id: String, count: Int): Unit =
    runs.updateOne(new Document("_id", id), Updates.set("sent", Int.box(count)))

  private def write(name: String, docs: Iterator[Document]): Unit = {
    docs.grouped(500).foreach { group =>
      val operations: Seq[WriteModel[Document]] = group.map { doc =>
        new ReplaceOneModel[Document](new Document("_id", doc.getString("_id")), doc, upsert)
      }
      db.getCollection(name).bulkWrite(operations.asJava)
    }
  }

  // Read only this run and ZIP codes touched by this micro-batch.
  def history(id: String, zips: Seq[String]): Vector[Daily] = {
    val filter = Filters.and(Filters.eq("run_id", id), Filters.in("zip", zips.asJava))
    val cursor = daily.find(filter)
      .projection(Projections.include("day", "zip", "reports", "estimate")).iterator()
    try cursor.asScala.map { doc =>
      Daily(doc.getString("day"), doc.getString("zip"),
        doc.getLong("reports").longValue(), doc.getLong("estimate").longValue())
    }.toVector finally cursor.close()
  }

  def save(id: String, batch: Long, results: Seq[Result]): Unit =
    write("live_daily", results.iterator.map { result =>
      val r = result.row
      val doc = new Document("_id", s"$id|${r.zip}|${r.day}").append("run_id", id)
        .append("day", r.day).append("zip", r.zip).append("batch_id", Long.box(batch))
        .append("reports", Long.box(r.reports)).append("estimate", Long.box(r.estimate))
        .append("prior_days", Int.box(result.priorDays)).append("alert", Boolean.box(result.alert))
      result.average.foreach(a => doc.append("previous_avg", Double.box(a)))
      doc
    })

  def total(id: String): Long = {
    val cursor = daily.find(new Document("run_id", id)).iterator()
    try cursor.asScala.map(_.getLong("reports").longValue()).sum finally cursor.close()
  }

  def accuracy(json: Iterator[String]): Unit =
    write("hll_accuracy", json.map(s => Document.parse(s)))

  // Publish all rounds atomically after both methods have finished.
  def saveBenchmark(file: String, reports: Long, zipDays: Int, lines: Seq[String]): Unit = {
    val samples = lines.map { line =>
      val Array(round, method, elapsed, peak) = line.split(",")
      new Document("round", Int.box(round.toInt)).append("method", method)
        .append("elapsed_ms", Double.box(elapsed.toDouble))
        .append("peak_bytes", Long.box(peak.toLong))
    }
    val result = new Document("_id", file).append("reports", Long.box(reports))
      .append("zip_days", Int.box(zipDays)).append("measured_at", new java.util.Date())
      .append("samples", samples.asJava)
    write("benchmark_results", Iterator(result))
  }

  override def close(): Unit = client.close()
}
