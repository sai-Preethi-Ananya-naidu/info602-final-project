package edu.vcu.final_proj

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object LocalityProfiles {

  def rankByOverdoseRate(analysisTable: DataFrame): DataFrame = {
    analysisTable
      .groupBy("place_name")
      .agg(
        round(avg(col("ed_visit_rate_per_10000")), 2).alias("avg_overdose_ed_rate"),
        sum(col("ed_visit_count")).alias("total_overdose_ed_visits"),
        sum(col("crash_total")).alias("total_crashes"),
        sum(col("night_crash_total")).alias("total_night_crashes"),
        round(avg(col("urban_crash_ratio")), 4).alias("avg_urban_crash_ratio"),
        round(avg(col("multi_vehicle_ratio")), 4).alias("avg_multi_vehicle_ratio")
      )
      .orderBy(desc("avg_overdose_ed_rate"))
  }

  def rankByCrashActivity(analysisTable: DataFrame): DataFrame = {
    analysisTable
      .groupBy("place_name")
      .agg(
        sum(col("crash_total")).alias("total_crashes"),
        round(avg(col("ed_visit_rate_per_10000")), 2).alias("avg_overdose_ed_rate"),
        sum(col("night_crash_total")).alias("total_night_crashes"),
        sum(col("urban_crash_total")).alias("total_urban_crashes"),
        sum(col("multi_vehicle_crash_total")).alias("total_multi_vehicle_crashes")
      )
      .orderBy(desc("total_crashes"))
  }

  def yearlyTrend(analysisTable: DataFrame): DataFrame = {
    analysisTable
      .groupBy("report_year")
      .agg(
        count(lit(1)).alias("locality_records"),
        round(avg(col("ed_visit_rate_per_10000")), 2).alias("avg_overdose_ed_rate"),
        sum(col("ed_visit_count")).alias("total_overdose_ed_visits"),
        sum(col("crash_total")).alias("total_crashes"),
        sum(col("night_crash_total")).alias("total_night_crashes")
      )
      .orderBy("report_year")
  }
}
