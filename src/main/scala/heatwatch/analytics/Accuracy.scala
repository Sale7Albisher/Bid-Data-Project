package heatwatch.analytics

import heatwatch.config.Settings
import heatwatch.consumer.ComplaintStream
import heatwatch.storage.MongoStore
import org.apache.spark.sql.SparkSession

object Accuracy {
  def run(spark: SparkSession, store: MongoStore): Unit = {
    val input = spark.read.option("header", "true").csv(Settings.input)
    ComplaintStream.clean(input).dropDuplicates("id").createOrReplaceTempView("complaints")
    val result = spark.sql("""
      SELECT concat_ws('|', zip, date_format(ts, 'yyyy-MM-dd')) AS _id,
             date_format(ts, 'yyyy-MM-dd') AS day, zip, count(*) AS reports,
             count(DISTINCT address) AS actual, approx_count_distinct(address, 0.05) AS estimate
      FROM complaints GROUP BY date_format(ts, 'yyyy-MM-dd'), zip
    """)
    import scala.collection.JavaConverters._
    store.accuracy(result.toJSON.toLocalIterator().asScala)
    println("Accuracy results saved to heatwatch.hll_accuracy")
  }
}
