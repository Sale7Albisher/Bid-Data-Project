package heatwatch.analytics

import heatwatch.storage.MongoStore
import java.nio.file.{Files, Paths}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import org.apache.spark.scheduler._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object HeatWatchBenchmark {
  // One non-adaptive collect job runs at a time. Wait for the asynchronous
  // listener to process its final task before reading the maximum.
  final class Peak(group: String) extends SparkListener {
    val done = new CountDownLatch(1)
    private var job = -1
    private var stages = Set.empty[Int]
    var bytes = -1L
    override def onJobStart(e: SparkListenerJobStart): Unit = {
      if (e.properties != null && group == e.properties.getProperty("spark.jobGroup.id")) {
        job = e.jobId
        stages = e.stageIds.toSet
      }
    }
    override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
      if (stages.contains(e.stageId) && e.taskMetrics != null)
        bytes = math.max(bytes, e.taskMetrics.peakExecutionMemory)
    }
    override def onJobEnd(e: SparkListenerJobEnd): Unit =
      if (e.jobId == job) done.countDown()
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local[2]").appName("HeatWatch benchmark")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.adaptive.enabled", "false").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    try {
      val file = args.headOption.getOrElse("data/heat_history.csv")
      val data = spark.read.option("header","true").csv(file).dropDuplicates("id")
        .select(to_date(col("created")).as("day"), col("zip"), col("address"))
        .na.drop().cache()
      val n = data.count()
      require(n > 0)
      println(s"Input $file   Reports $n")
      val lines = scala.collection.mutable.ArrayBuffer("round,method,elapsed_ms,max_task_peak_execution_bytes")
      var zipDays = 0
      val methods = Seq("Exact", "HLL++")
      for (round <- 0 to 6) {
        val results = (if (round % 2 == 0) methods else methods.reverse).map { name =>
          val agg = if (name == "Exact") countDistinct("address")
                    else approx_count_distinct(col("address"), 0.05)
          val query = data.groupBy("day","zip").agg(agg.as("addresses"))
            .withColumn("day", col("day").cast("string"))
          val group = s"benchmark-$round-$name"
          val peak = new Peak(group)
          sc.addSparkListener(peak)
          sc.setJobGroup(group, group)
          try {
            val start = System.nanoTime()
            val rows = query.collect()
            val ms = (System.nanoTime() - start) / 1000000.0
            require(peak.done.await(60, TimeUnit.SECONDS) && peak.bytes >= 0, "Missing task metrics")
            if (round > 0) lines += s"$round,$name,$ms,${peak.bytes}"
            name -> rows.map(r => (r.getString(0), r.getString(1)) -> r.getLong(2)).toMap
          } finally {
            sc.clearJobGroup()
            sc.removeSparkListener(peak)
          }
        }.toMap
        val exact = results("Exact")
        val approx = results("HLL++")
        require(exact.keySet == approx.keySet)
        if (round == 0) {
          zipDays = exact.size
          val errors = exact.iterator.map { case (key, value) =>
            100.0 * math.abs(approx(key) - value) / value
          }.toVector
          println(f"ZIP-days ${errors.size}%d  Mean absolute error ${errors.sum/errors.size}%.4f%%  Maximum ${errors.max}%.2f%%")
        }
      }
      println("===== HEATWATCH BENCHMARK =====")
      def median(xs: Seq[Double]): Double = (xs.sorted.apply(2) + xs.sorted.apply(3)) / 2.0
      methods.foreach { method =>
        val runs = lines.tail.map(_.split(",")).filter(_(1) == method)
        val ms = median(runs.map(_(2).toDouble))
        val mib = median(runs.map(_(3).toDouble)) / 1048576.0
        println(f"$method%s  Median runtime $ms%.2f ms  Median largest task peak $mib%.3f MiB")
      }
      val out = Paths.get("benchmark-" + Paths.get(file).getFileName.toString.stripSuffix(".csv") + "-" + System.currentTimeMillis() + ".csv")
      Files.write(out, (lines.mkString("\n") + "\n").getBytes("UTF-8"))
      println(s"Raw measurements saved to $out")
      val store = new MongoStore
      try store.saveBenchmark(Paths.get(file).getFileName.toString, n, zipDays, lines.tail.toVector)
      finally store.close()
      println("Saved six measured rounds to heatwatch.benchmark_results")
    } finally spark.stop()
  }
}
