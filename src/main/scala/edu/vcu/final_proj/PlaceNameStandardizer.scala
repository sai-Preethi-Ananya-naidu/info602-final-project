package edu.vcu.final_proj

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

object PlaceNameStandardizer {

  def standardize(placeColumn: Column): Column = {
    val lowerTrimmed = lower(trim(placeColumn))

    val withoutJurisCode = regexp_replace(lowerTrimmed, "^[0-9]{3}\\.\\s*", "")
    val withoutCounty = regexp_replace(withoutJurisCode, "\\s+county$", "")
    val withoutCityPrefix = regexp_replace(withoutCounty, "^city of\\s+", "")
    val withoutTownPrefix = regexp_replace(withoutCityPrefix, "^town of\\s+", "")

    trim(withoutTownPrefix)
  }
}
