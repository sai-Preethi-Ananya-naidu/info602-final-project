package edu.vcu.final_proj

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object CrashActivityPrep {

  def prepare(rawCrash: DataFrame): DataFrame = {
    rawCrash
      .filter(col("Crash Year").between(2021, 2025))
      .withColumn("report_year", col("Crash Year").cast("int"))
      .withColumn(
        "place_name",
        PlaceNameStandardizer.standardize(col("Physical Juris Name"))
      )
      .withColumn("vehicle_count_value", col("Vehicle Count").cast("double"))
      .withColumn("injured_people_value", col("Persons Injured").cast("double"))
      .withColumn(
        "night_flag",
        when(col("Night?") === "Yes", 1).otherwise(0)
      )
      .withColumn(
        "urban_flag",
        when(lower(trim(col("Area Type"))) === "urban", 1).otherwise(0)
      )
      .withColumn(
        "rural_flag",
        when(lower(trim(col("Area Type"))) === "rural", 1).otherwise(0)
      )
      .withColumn(
        "multi_vehicle_flag",
        when(col("vehicle_count_value") >= 3, 1).otherwise(0)
      )
      .withColumn(
        "injury_flag",
        when(col("injured_people_value") > 0, 1).otherwise(0)
      )
  }
}
