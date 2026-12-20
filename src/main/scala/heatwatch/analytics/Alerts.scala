package heatwatch.analytics

import org.apache.spark.sql.SparkSession

case class Daily(day: String, zip: String, reports: Long, estimate: Long)
case class Result(row: Daily, priorDays: Int, average: Option[Double], alert: Boolean)

final class Alerts(spark: SparkSession) {
  import spark.implicits._

  def update(history: Seq[Daily], changes: Seq[Daily]): Seq[Result] = {
    // Incoming rows already contain cumulative window totals. Replace matching
    // values instead of adding them again when a partial day is updated.
    history.toDS().createOrReplaceTempView("hw_previous")
    changes.toDS().createOrReplaceTempView("hw_incoming")
    try {
      spark.sql("""
        WITH merged AS (
          SELECT coalesce(i.zip, h.zip) AS zip, coalesce(i.day, h.day) AS day,
                 coalesce(i.reports, h.reports) AS reports,
                 coalesce(i.estimate, h.estimate) AS estimate,
                 IF(i.day IS NULL, 0, 1) AS changed
          FROM hw_previous h FULL OUTER JOIN hw_incoming i
            ON h.zip = i.zip AND h.day = i.day
        ), scored AS (
          SELECT *, count(*) OVER prior_week AS prior_days,
                 avg(estimate) OVER prior_week AS baseline,
                 max(changed) OVER prior_week AS changed_prior
          FROM merged
          WINDOW prior_week AS (
            PARTITION BY zip ORDER BY day ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
          )
        )
        SELECT day, zip, reports, estimate, prior_days,
               CASE WHEN prior_days = 7 THEN baseline END AS previous_avg,
               (prior_days = 7 AND estimate >= 10 AND estimate >= 2 * baseline) AS alert
        FROM scored
        WHERE changed = 1 OR changed_prior = 1
      """).collect().toVector.map { r =>
        val daily = Daily(r.getString(0), r.getString(1), r.getLong(2), r.getLong(3))
        val average = if (r.isNullAt(5)) None else Some(r.getDouble(5))
        Result(daily, r.getLong(4).toInt, average, r.getBoolean(6))
      }
    } finally {
      spark.catalog.dropTempView("hw_previous")
      spark.catalog.dropTempView("hw_incoming")
    }
  }
}
