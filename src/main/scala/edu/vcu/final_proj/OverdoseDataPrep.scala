package edu.vcu.final_proj

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object OverdoseDataPrep {

  def prepare(rawOverdose: DataFrame): DataFrame = {
    rawOverdose
      .filter(col("Overdose ED Visit Patient Geography Level") === "Locality")
      .filter(col("Overdose ED Visit Drug Type") === "All Drug")
      .filter(col("Overdose ED Visit Year").between(2021, 2025))
      .withColumn("report_year", col("Overdose ED Visit Year").cast("int"))
      .withColumn(
        "place_name",
        PlaceNameStandardizer.standardize(col("Overdose ED Visit Patient Geography Name"))
      )
      .withColumn(
        "ed_visit_count",
        col("Overdose ED Visit Count").cast("double")
      )
      .withColumn(
        "ed_visit_rate_per_10000",
        col("Overdose ED Visit Rate per 10,000 visits").cast("double")
      )
      .select(
        col("report_year"),
        col("place_name"),
        col("ed_visit_count"),
        col("ed_visit_rate_per_10000")
      )
  }
}
