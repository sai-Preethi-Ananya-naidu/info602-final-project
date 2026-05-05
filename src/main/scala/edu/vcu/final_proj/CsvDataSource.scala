package edu.vcu.final_proj

import org.apache.spark.sql.{DataFrame, SparkSession}

object CsvDataSource {

  def load(spark: SparkSession, path: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .option("mode", "PERMISSIVE")
      .csv(path)
  }
}
