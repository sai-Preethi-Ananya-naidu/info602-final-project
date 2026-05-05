# Virginia Locality Crash Activity and Overdose ED Visit Patterns

## Overview

This repository contains a Spark-based analysis for **INFO 602: Big Data Analytics with Cloud Platforms**.

The project studies whether Virginia localities with heavier crash activity also show higher rates of overdose-related emergency department visits. Rather than treating traffic crashes as a direct cause of overdose visits, this analysis treats both datasets as indicators of broader locality-level public risk.

The guiding proposition is:

> Virginia localities with greater crash activity, especially nighttime crashes and urban crash concentration, are more likely to show elevated overdose emergency department visit rates.

The analysis is descriptive and model-free. It uses Spark to clean, aggregate, join, and compare public datasets at the locality-year level.

---

## Analytical Focus

The central question is:

> When Virginia localities are grouped by crash activity, do the groups with higher crash activity also have higher overdose ED visit rates?

The project compares overdose ED visit rates across four crash activity dimensions:

- Overall crash volume
- Nighttime crash activity
- Urban crash concentration
- Multi-vehicle crash activity

The purpose is not to prove causation. The goal is to identify whether the two types of burden appear together in the same locality-year records.

---

## Data Sources

Two public Virginia datasets are used.

### VDH PUD Overdose ED Visits by Year and Geography

This dataset provides overdose emergency department visit counts and rates by year, geography, and drug type.

Columns used in this project include:

- `Overdose ED Visit Year`
- `Overdose ED Visit Drug Type`
- `Overdose ED Visit Patient Geography Level`
- `Overdose ED Visit Patient Geography Name`
- `Overdose ED Visit Count`
- `Overdose ED Visit Rate per 10,000 visits`

Filtering applied:

- Geography level: `Locality`
- Drug type: `All Drug`
- Years: `2021–2025`

### CrashData Basic

This dataset contains Virginia crash records with information about crash year, location, area type, vehicle count, injury count, and nighttime crash status.

Columns used in this project include:

- `Crash Year`
- `Physical Juris Name`
- `Vehicle Count`
- `Persons Injured`
- `Area Type`
- `Night?`

Filtering applied:

- Years: `2021–2025`

---

## Local Data Setup

The raw CSV files are intentionally not committed to this repository. They are large and are ignored by Git.

The repository keeps the `data/` folder through a `.gitkeep` file. The actual CSV files must be added locally.

The `.gitignore` includes:

```text
data/*.csv
```

Before running the project, place the two required files in the `data/` folder using these exact names:

```text
data/
├── crashdata.csv
└── vhdpuddata.csv
```

Expected files:

| Local filename | Description |
|---|---|
| `crashdata.csv` | CrashData Basic dataset |
| `vhdpuddata.csv` | VDH overdose ED visits dataset |

Check that the files are present:

```bash
ls data
```

Expected output:

```text
crashdata.csv  vhdpuddata.csv
```

---

## Processing Approach

This project uses the Spark DataFrame API in Scala. The analysis is intentionally model-free and relies on grouped summaries instead of statistical modeling.

The main processing steps are:

1. Read both CSV files with Spark.
2. Filter both datasets to the overlapping years, `2021–2025`.
3. Keep only locality-level, all-drug overdose ED visit records.
4. Normalize locality names so both datasets can be joined.
5. Create crash activity indicators:
   - nighttime crash
   - urban crash
   - rural crash
   - multi-vehicle crash
   - injury crash
6. Aggregate crash records by locality and year.
7. Join the crash rollup table with the overdose table.
8. Assign locality-year records to low, medium, and high crash activity groups.
9. Compare average overdose ED visit rates across those groups.
10. Export the resulting summary tables.

---

## Repository Layout

```text
final_proj/
├── build.sbt
├── README.md
├── .gitignore
├── data/
│   └── .gitkeep
├── project/
│   ├── build.properties
│   └── plugins.sbt
└── src/
    └── main/
        └── scala/
            └── edu/
                └── vcu/
                    └── final_proj/
                        ├── ActivityBuckets.scala
                        ├── AnalysisJoiner.scala
                        ├── CrashActivityPrep.scala
                        ├── CrashActivityRollups.scala
                        ├── CsvDataSource.scala
                        ├── LocalityProfiles.scala
                        ├── OverdoseDataPrep.scala
                        ├── PlaceNameStandardizer.scala
                        ├── ProjectRunner.scala
                        └── ResultExporter.scala
```

Local-only input files should be placed here:

```text
data/
├── .gitkeep
├── crashdata.csv
└── vhdpuddata.csv
```

Spark creates the following output folders after the job runs:

```text
output/
├── analysis_table_bucketed/
├── crash_activity_rankings/
├── crash_volume_summary/
├── multi_vehicle_summary/
├── night_activity_summary/
├── overdose_rate_rankings/
├── urban_intensity_summary/
└── yearly_trend_summary/
```

A separate `final_outputs/` folder can be created to store renamed copies of Spark’s `part-*.csv` files:

```text
final_outputs/
├── analysis_table_bucketed.csv
├── crash_activity_rankings.csv
├── crash_volume_summary.csv
├── multi_vehicle_summary.csv
├── night_activity_summary.csv
├── overdose_rate_rankings.csv
├── urban_intensity_summary.csv
└── yearly_trend_summary.csv
```

---

## Source Code Guide

The Scala source files are separated by responsibility.

| File | Purpose |
|---|---|
| `ProjectRunner.scala` | Main entry point for the Spark application |
| `CsvDataSource.scala` | Reads CSV files into DataFrames |
| `PlaceNameStandardizer.scala` | Cleans locality names for consistent joins |
| `OverdoseDataPrep.scala` | Filters and prepares the overdose ED visit dataset |
| `CrashActivityPrep.scala` | Prepares crash indicators such as night, urban, and multi-vehicle flags |
| `CrashActivityRollups.scala` | Aggregates crash records by locality and year |
| `AnalysisJoiner.scala` | Joins overdose and crash data into one analysis table |
| `ActivityBuckets.scala` | Builds crash activity groups and grouped summary tables |
| `LocalityProfiles.scala` | Produces locality rankings and yearly trend outputs |
| `ResultExporter.scala` | Writes DataFrame outputs as CSV folders |

---

## Environment

The project was developed with:

- WSL2
- OpenJDK 11
- Scala 2.12
- Apache Spark 3.1.1
- sbt 1.8.2

---

## Running the Project

From the project root, build the project:

```bash
sbt package
```

Run the Spark application:

```bash
spark-submit \
  --class edu.vcu.final_proj.ProjectRunner \
  target/scala-2.12/final_proj_2.12-0.0.1.jar \
  data/vhdpuddata.csv \
  data/crashdata.csv \
  output
```

Spark writes each output as a folder containing a `part-*.csv` file. To copy those into easier filenames, run:

```bash
mkdir -p final_outputs

cp output/crash_volume_summary/part-*.csv final_outputs/crash_volume_summary.csv
cp output/night_activity_summary/part-*.csv final_outputs/night_activity_summary.csv
cp output/urban_intensity_summary/part-*.csv final_outputs/urban_intensity_summary.csv
cp output/multi_vehicle_summary/part-*.csv final_outputs/multi_vehicle_summary.csv
cp output/overdose_rate_rankings/part-*.csv final_outputs/overdose_rate_rankings.csv
cp output/crash_activity_rankings/part-*.csv final_outputs/crash_activity_rankings.csv
cp output/yearly_trend_summary/part-*.csv final_outputs/yearly_trend_summary.csv
cp output/analysis_table_bucketed/part-*.csv final_outputs/analysis_table_bucketed.csv
```

Preview the main results:

```bash
cat final_outputs/crash_volume_summary.csv
cat final_outputs/night_activity_summary.csv
cat final_outputs/urban_intensity_summary.csv
cat final_outputs/multi_vehicle_summary.csv
head -20 final_outputs/overdose_rate_rankings.csv
```

---

## Generated Outputs

The Spark job creates eight output tables.

| Output | Description |
|---|---|
| `analysis_table_bucketed` | Joined locality-year table with overdose, crash, and bucket fields |
| `crash_volume_summary` | Average overdose ED rate by total crash volume group |
| `night_activity_summary` | Average overdose ED rate by nighttime crash group |
| `urban_intensity_summary` | Average overdose ED rate by urban crash concentration group |
| `multi_vehicle_summary` | Average overdose ED rate by multi-vehicle crash group |
| `overdose_rate_rankings` | Localities ranked by average overdose ED visit rate |
| `crash_activity_rankings` | Localities ranked by total crash activity |
| `yearly_trend_summary` | Yearly summary across joined locality-year records |

---

## Results Summary

### Total Crash Volume

| Group | Locality-Year Records | Avg Total Crashes | Avg Overdose ED Rate | Avg Overdose ED Count |
|---|---:|---:|---:|---:|
| Low | 282 | 233.20 | 48.15 | 48.06 |
| Medium | 116 | 1106.74 | 53.41 | 181.42 |
| High | 37 | 4336.38 | 51.72 | 590.38 |

The medium and high crash-volume groups both had higher overdose ED visit rates than the low group. The pattern supports the proposition, although the high group is slightly lower than the medium group.

### Nighttime Crash Activity

| Group | Locality-Year Records | Avg Night Crashes | Avg Night Crash Ratio | Avg Overdose ED Rate | Avg Overdose ED Count |
|---|---:|---:|---:|---:|---:|
| Low | 204 | 56.07 | 0.3358 | 46.22 | 34.02 |
| Medium | 195 | 252.75 | 0.3221 | 53.45 | 146.84 |
| High | 36 | 1225.31 | 0.2816 | 50.98 | 578.86 |

The medium and high nighttime crash groups had higher overdose ED visit rates than the low group. This suggests partial overlap between nighttime crash activity and overdose ED burden.

### Urban Crash Intensity

| Group | Locality-Year Records | Avg Urban Crash Ratio | Avg Urban Crashes | Avg Overdose ED Rate | Avg Overdose ED Count |
|---|---:|---:|---:|---:|---:|
| Low | 305 | 0.0535 | 30.70 | 47.57 | 55.16 |
| Medium | 50 | 0.5654 | 641.42 | 55.58 | 144.36 |
| High | 80 | 0.9885 | 2560.30 | 55.02 | 409.59 |

Urban crash intensity produced the strongest separation. The medium and high urban-intensity groups had average overdose ED visit rates near 55, while the low group averaged 47.57.

### Multi-Vehicle Crash Activity

| Group | Locality-Year Records | Avg Multi-Vehicle Crashes | Avg Multi-Vehicle Ratio | Avg Overdose ED Rate | Avg Overdose ED Count |
|---|---:|---:|---:|---:|---:|
| Low | 350 | 15.92 | 0.0374 | 48.99 | 60.86 |
| Medium | 82 | 309.12 | 0.1165 | 53.93 | 428.12 |
| High | 3 | 829.67 | 0.1445 | 39.33 | 19.67 |

The multi-vehicle result should be interpreted carefully. The high group contains only three locality-year records, so the low-to-medium increase is more useful than the high-bucket value.

---

## Locality-Level Observations

The highest average overdose ED visit rates appeared in both urban and non-urban localities.

| Locality | Avg Overdose ED Rate | Total Overdose ED Visits | Total Crashes | Total Night Crashes | Avg Urban Crash Ratio |
|---|---:|---:|---:|---:|---:|
| Amherst | 100.86 | 567 | 2,259 | 839 | 0.6021 |
| Lynchburg | 98.84 | 1,780 | 5,534 | 1,179 | 1.0000 |
| Portsmouth | 97.18 | 3,453 | 6,311 | 2,019 | 1.0000 |
| Patrick | 84.72 | 158 | 905 | 294 | 0.0000 |
| Appomattox | 84.36 | 227 | 869 | 317 | 0.0000 |
| Buchanan | 83.28 | 452 | 1,346 | 387 | 0.0000 |

This shows that high overdose ED visit rates are not restricted to large urban localities. Some smaller localities also appear near the top of the overdose-rate ranking.

---

## Conclusion

The findings provide partial support for the proposition.

Crash volume and nighttime crash activity both show higher overdose ED visit rates in the medium and high groups compared with the low groups. Urban crash intensity shows the clearest separation, with medium and high urban-intensity groups having noticeably higher overdose ED visit rates than the low urban-intensity group.

Overall, the results suggest that certain Virginia localities may experience overlapping public-health and transportation-safety burdens. The analysis should not be interpreted as causal because it uses aggregate locality-year data and descriptive comparisons.

---

## Limitations

Important limitations include:

- The analysis is based on locality-year aggregates, not individual-level records.
- The results show association, not causation.
- Manual bucket thresholds affect the grouped comparisons.
- Locality-name standardization may not perfectly resolve all naming differences.
- Crash totals can be affected by population size, road network size, and traffic volume.
- Overdose ED visit rates only capture emergency department visits, not all overdose incidents.
- The high multi-vehicle group has only three locality-year records, making that result unstable.

---

## Reproducibility

To reproduce the analysis:

1. Clone the repository.
2. Download the two required datasets.
3. Rename them to:
   - `crashdata.csv`
   - `vhdpuddata.csv`
4. Place both files in the `data/` directory.
5. Run `sbt package`.
6. Run the `spark-submit` command listed above.
7. Copy the Spark `part-*.csv` outputs into `final_outputs/` if desired.

---

## Author

Sai Preethi Ananya Naidu  
INFO 602: Big Data Analytics with Cloud Platforms  
Virginia Commonwealth University