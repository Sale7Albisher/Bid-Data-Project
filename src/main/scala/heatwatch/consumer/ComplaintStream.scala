package heatwatch.consumer

import heatwatch.config.Settings
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.StructType

object ComplaintStream {
  def clean(input: DataFrame): DataFrame = input.na.drop()
    .filter(col("zip").rlike("^[0-9]{5}$") && col("address").rlike("^[a-f0-9]{64}$"))
    .withColumn("ts", to_timestamp(col("created"))).filter(col("ts").isNotNull)

  def start(spark: SparkSession, topic: String, runId: String)
           (sink: (DataFrame, Long) => Unit): StreamingQuery = {
    val schema = StructType.fromDDL("id STRING, created STRING, zip STRING, address STRING")
    val messages = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", Settings.broker)
      .option("subscribe", topic).option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", "10000").load()
    val events = clean(messages.select(
      from_json(col("value").cast("string"), schema).as("event")).select("event.*"))

    // Keep the sliding aggregation. Publish only midnight windows for daily totals.
    events.withWatermark("ts", "2 hours")
      .groupBy(window(col("ts"), "24 hours", "1 hour"), col("zip"))
      .agg(count("*").as("reports"), approx_count_distinct(col("address"), 0.05).as("estimate"))
      .filter(hour(col("window.start")) === 0)
      .select(date_format(col("window.start"), "yyyy-MM-dd").as("day"),
        col("zip"), col("reports"), col("estimate"))
      .writeStream.outputMode("update")
      .option("checkpointLocation", "checkpoints/live/" + runId)
      .trigger(Trigger.ProcessingTime("5 seconds")).foreachBatch(sink).start()
  }
}
