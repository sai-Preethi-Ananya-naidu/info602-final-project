package edu.vcu.final_proj

import org.apache.spark.sql.DataFrame

object AnalysisJoiner {

  def joinOverdoseAndCrash(overdosePrepared: DataFrame, crashRollup: DataFrame): DataFrame = {
    overdosePrepared
      .join(crashRollup, Seq("report_year", "place_name"), "inner")
      .cache()
  }
}

