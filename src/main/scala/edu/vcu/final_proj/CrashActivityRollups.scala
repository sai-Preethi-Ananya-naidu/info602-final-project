package edu.vcu.final_proj

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object CrashActivityRollups {

  def localityYearRollup(preparedCrash: DataFrame): DataFrame = {
    preparedCrash
      .groupBy("report_year", "place_name")
      .agg(
        count(lit(1)).alias("crash_total"),
        sum(col("night_flag")).alias("night_crash_total"),
        sum(col("urban_flag")).alias("urban_crash_total"),
        sum(col("rural_flag")).alias("rural_crash_total"),
        sum(col("multi_vehicle_flag")).alias("multi_vehicle_crash_total"),
        sum(col("injury_flag")).alias("injury_crash_total"),
        sum(col("injured_people_value")).alias("injured_people_total"),
        round(avg(col("vehicle_count_value")), 2).alias("avg_vehicle_count")
      )
      .withColumn(
        "night_crash_ratio",
        round(col("night_crash_total") / col("crash_total"), 4)
      )
      .withColumn(
        "urban_crash_ratio",
        round(col("urban_crash_total") / col("crash_total"), 4)
      )
      .withColumn(
        "multi_vehicle_ratio",
        round(col("multi_vehicle_crash_total") / col("crash_total"), 4)
      )
  }
}
