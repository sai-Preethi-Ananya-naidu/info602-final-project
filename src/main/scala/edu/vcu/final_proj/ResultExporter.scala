package edu.vcu.final_proj

import org.apache.spark.sql.DataFrame

object ResultExporter {

  def writeCsv(dataFrame: DataFrame, destination: String): Unit = {
    dataFrame
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(destination)
  }
}
