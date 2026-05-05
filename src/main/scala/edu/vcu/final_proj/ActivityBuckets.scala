package edu.vcu.final_proj

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object ActivityBuckets {

  def attachBuckets(joinedData: DataFrame): DataFrame = {
    joinedData
      .withColumn(
        "crash_volume_group",
        when(col("crash_total") <= 500, "Low")
          .when(col("crash_total") <= 2500, "Medium")
          .otherwise("High")
      )
      .withColumn(
        "night_activity_group",
        when(col("night_crash_total") <= 100, "Low")
          .when(col("night_crash_total") <= 700, "Medium")
          .otherwise("High")
      )
      .withColumn(
        "urban_intensity_group",
        when(col("urban_crash_ratio") < 0.40, "Low")
          .when(col("urban_crash_ratio") < 0.80, "Medium")
          .otherwise("High")
      )
      .withColumn(
        "multi_vehicle_group",
        when(col("multi_vehicle_crash_total") <= 100, "Low")
          .when(col("multi_vehicle_crash_total") <= 800, "Medium")
          .otherwise("High")
      )
  }

  def summarizeCrashVolume(bucketedData: DataFrame): DataFrame = {
    bucketedData
      .groupBy("crash_volume_group")
      .agg(
        count(lit(1)).alias("locality_year_records"),
        round(avg(col("crash_total")), 2).alias("avg_crash_total"),
        round(avg(col("ed_visit_rate_per_10000")), 2).alias("avg_overdose_ed_rate"),
        round(avg(col("ed_visit_count")), 2).alias("avg_overdose_ed_count")
      )
      .orderBy(bucketSort(col("crash_volume_group")))
  }

  def summarizeNightActivity(bucketedData: DataFrame): DataFrame = {
    bucketedData
      .groupBy("night_activity_group")
      .agg(
        count(lit(1)).alias("locality_year_records"),
        round(avg(col("night_crash_total")), 2).alias("avg_night_crashes"),
        round(avg(col("night_crash_ratio")), 4).alias("avg_night_crash_ratio"),
        round(avg(col("ed_visit_rate_per_10000")), 2).alias("avg_overdose_ed_rate"),
        round(avg(col("ed_visit_count")), 2).alias("avg_overdose_ed_count")
      )
      .orderBy(bucketSort(col("night_activity_group")))
  }

  def summarizeUrbanIntensity(bucketedData: DataFrame): DataFrame = {
    bucketedData
      .groupBy("urban_intensity_group")
      .agg(
        count(lit(1)).alias("locality_year_records"),
        round(avg(col("urban_crash_ratio")), 4).alias("avg_urban_crash_ratio"),
        round(avg(col("urban_crash_total")), 2).alias("avg_urban_crashes"),
        round(avg(col("ed_visit_rate_per_10000")), 2).alias("avg_overdose_ed_rate"),
        round(avg(col("ed_visit_count")), 2).alias("avg_overdose_ed_count")
      )
      .orderBy(bucketSort(col("urban_intensity_group")))
  }

  def summarizeMultiVehicleActivity(bucketedData: DataFrame): DataFrame = {
    bucketedData
      .groupBy("multi_vehicle_group")
      .agg(
        count(lit(1)).alias("locality_year_records"),
        round(avg(col("multi_vehicle_crash_total")), 2).alias("avg_multi_vehicle_crashes"),
        round(avg(col("multi_vehicle_ratio")), 4).alias("avg_multi_vehicle_ratio"),
        round(avg(col("ed_visit_rate_per_10000")), 2).alias("avg_overdose_ed_rate"),
        round(avg(col("ed_visit_count")), 2).alias("avg_overdose_ed_count")
      )
      .orderBy(bucketSort(col("multi_vehicle_group")))
  }

  private def bucketSort(bucketColumn: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    when(bucketColumn === "Low", 1)
      .when(bucketColumn === "Medium", 2)
      .otherwise(3)
  }
}
