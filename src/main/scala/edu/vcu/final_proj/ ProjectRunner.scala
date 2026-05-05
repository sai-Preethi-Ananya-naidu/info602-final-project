package edu.vcu.final_proj

import org.apache.spark.sql.SparkSession

object ProjectRunner {

  def main(args: Array[String]): Unit = {

    if (args.length != 3) {
      System.err.println("Usage: ProjectRunner <overdose_csv> <crash_csv> <output_directory>")
      System.exit(1)
    }

    val overdoseCsvPath = args(0)
    val crashCsvPath = args(1)
    val outputDirectory = args(2)

    val spark = SparkSession.builder()
      .appName("Virginia Overdose ED Visits and Crash Activity Analysis")
      .getOrCreate()

    try {
      val overdoseRaw = CsvDataSource.load(spark, overdoseCsvPath)
      val crashRaw = CsvDataSource.load(spark, crashCsvPath)

      val overdosePrepared = OverdoseDataPrep.prepare(overdoseRaw)
      val crashPrepared = CrashActivityPrep.prepare(crashRaw)

      val crashRollup = CrashActivityRollups.localityYearRollup(crashPrepared)
      val analysisTable = AnalysisJoiner.joinOverdoseAndCrash(overdosePrepared, crashRollup)

      val bucketedTable = ActivityBuckets.attachBuckets(analysisTable)

      val crashVolumeSummary = ActivityBuckets.summarizeCrashVolume(bucketedTable)
      val nightActivitySummary = ActivityBuckets.summarizeNightActivity(bucketedTable)
      val urbanIntensitySummary = ActivityBuckets.summarizeUrbanIntensity(bucketedTable)
      val multiVehicleSummary = ActivityBuckets.summarizeMultiVehicleActivity(bucketedTable)

      val overdoseRanking = LocalityProfiles.rankByOverdoseRate(analysisTable)
      val crashActivityRanking = LocalityProfiles.rankByCrashActivity(analysisTable)
      val yearlyTrend = LocalityProfiles.yearlyTrend(analysisTable)

      println("Joined analysis row count:")
      println(analysisTable.count())

      println("Joined analysis sample:")
      analysisTable.show(20, truncate = false)

      println("Summary by total crash volume:")
      crashVolumeSummary.show(false)

      println("Summary by nighttime crash activity:")
      nightActivitySummary.show(false)

      println("Summary by urban crash intensity:")
      urbanIntensitySummary.show(false)

      println("Summary by multi-vehicle crash activity:")
      multiVehicleSummary.show(false)

      println("Top localities by average overdose ED visit rate:")
      overdoseRanking.show(20, truncate = false)

      println("Top localities by total crash activity:")
      crashActivityRanking.show(20, truncate = false)

      println("Yearly trend summary:")
      yearlyTrend.show(false)

      ResultExporter.writeCsv(bucketedTable, s"$outputDirectory/analysis_table_bucketed")
      ResultExporter.writeCsv(crashVolumeSummary, s"$outputDirectory/crash_volume_summary")
      ResultExporter.writeCsv(nightActivitySummary, s"$outputDirectory/night_activity_summary")
      ResultExporter.writeCsv(urbanIntensitySummary, s"$outputDirectory/urban_intensity_summary")
      ResultExporter.writeCsv(multiVehicleSummary, s"$outputDirectory/multi_vehicle_summary")
      ResultExporter.writeCsv(overdoseRanking, s"$outputDirectory/overdose_rate_rankings")
      ResultExporter.writeCsv(crashActivityRanking, s"$outputDirectory/crash_activity_rankings")
      ResultExporter.writeCsv(yearlyTrend, s"$outputDirectory/yearly_trend_summary")

    } finally {
      spark.stop()
    }
  }
}
