from __future__ import annotations

import os
import sys
from pathlib import Path
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F


# Project root: h1b-visa-big-data-analytics/
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_PATH = PROJECT_ROOT / "data" / "raw" / "h1b_visa" / "h1b_kaggle.csv"
OUTPUT_DIR = PROJECT_ROOT / "data" / "analytics"

EXPECTED_TOTAL_ROWS = 3_002_458
EXPECTED_ROWS_WITH_YEAR = 3_002_445
EXPECTED_YEARLY_2011 = 358_767

REQUIRED_SOURCE_COLUMNS = {
    "Unnamed: 0",
    "CASE_STATUS",
    "EMPLOYER_NAME",
    "SOC_NAME",
    "JOB_TITLE",
    "FULL_TIME_POSITION",
    "PREVAILING_WAGE",
    "YEAR",
    "WORKSITE",
    "lon",
    "lat",
}


def _clean_text(column_name: str, uppercase: bool = False) -> F.Column:
    """Trim a source text field and convert empty strings to NULL."""
    value = F.trim(F.col(column_name))
    if uppercase:
        value = F.upper(value)
    return F.when(value.isNull() | (value == ""), F.lit(None)).otherwise(value)


def _safe_cast(expression: str, data_type: str) -> F.Column:
    """Cast irregular CSV values safely; invalid values become NULL."""
    return F.expr(f"try_cast(NULLIF(TRIM(`{expression}`), '') AS {data_type})")


def _write_csv(dataframe: DataFrame, filename: str) -> None:
    """Write a small aggregate DataFrame as one ordinary CSV file.

    The large source dataset is never converted to Pandas. Only the compact
    aggregate outputs (a few rows or a few dozen rows) are converted.
    """
    output_path = OUTPUT_DIR / filename
    pandas_df = dataframe.toPandas()
    pandas_df.to_csv(output_path, index=False, encoding="utf-8-sig")
    print(f"Saved: {output_path.relative_to(PROJECT_ROOT)} ({len(pandas_df):,} rows)")


def _build_clean_dataframe(spark: SparkSession) -> DataFrame:
    print(f"Reading source CSV: {RAW_PATH}")

    
    raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .option("encoding", "UTF-8")

        # CSV double-quote escaping
        .option("quote", '"')
        .option("escape", '"')

        # Treat NA as missing value
        .option("nullValue", "NA")

        # Handle whitespace
        .option("ignoreLeadingWhiteSpace", "true")
        .option("ignoreTrailingWhiteSpace", "true")

        .csv(str(RAW_PATH))
    )


    # The source CSV has a blank header for its first index column.
    # Pandas displays that blank header as "Unnamed: 0", while Spark may
    # expose it as "_c0". Normalize that first field to a stable name.
    if "Unnamed: 0" not in raw.columns:
        missing_except_index = (
            REQUIRED_SOURCE_COLUMNS - {"Unnamed: 0"}
        ).difference(raw.columns)
        if not missing_except_index and len(raw.columns) == len(REQUIRED_SOURCE_COLUMNS):
            original_first_column = raw.columns[0]
            raw = raw.withColumnRenamed(original_first_column, "Unnamed: 0")
            print(
                "Normalized first CSV column "
                f"{original_first_column!r} to 'Unnamed: 0'."
            )

    missing_columns = REQUIRED_SOURCE_COLUMNS.difference(raw.columns)
    if missing_columns:
        raise ValueError(
            "CSV columns do not match the expected H-1B dataset. Missing: "
            + ", ".join(sorted(missing_columns))
            + f". Detected columns: {raw.columns}"
        )

    # Select and normalize fields while keeping every source row.
    clean = raw.select(
        _safe_cast("Unnamed: 0", "BIGINT").alias("source_row_id"),
        _clean_text("CASE_STATUS", uppercase=True).alias("case_status"),
        _clean_text("EMPLOYER_NAME").alias("employer_name"),
        _clean_text("SOC_NAME").alias("soc_name"),
        _clean_text("JOB_TITLE").alias("job_title"),
        _clean_text("FULL_TIME_POSITION", uppercase=True).alias("full_time_position"),
        _safe_cast("PREVAILING_WAGE", "DOUBLE").alias("prevailing_wage"),
        # The source has both 2011 and 2011.0 representations.
        # Convert through DOUBLE before casting to INT.
        F.expr(
            "try_cast(try_cast(NULLIF(TRIM(`YEAR`), '') AS DOUBLE) AS INT)"
        ).alias("year"),
        _clean_text("WORKSITE").alias("worksite"),
        _safe_cast("lon", "DOUBLE").alias("lon"),
        _safe_cast("lat", "DOUBLE").alias("lat"),
    )

    return clean


def _build_overview(clean: DataFrame) -> DataFrame:
    return clean.agg(
        F.count(F.lit(1)).alias("total_dataset_records"),
        F.count("year").alias("records_with_year"),
        F.sum(F.when(F.col("year").isNull(), 1).otherwise(0)).alias("records_missing_year"),
        F.countDistinct("year").alias("distinct_years"),
        F.min("year").alias("earliest_year"),
        F.max("year").alias("latest_year"),
        F.sum(F.when(F.col("case_status").isNull(), 1).otherwise(0)).alias("missing_case_status"),
        F.sum(F.when(F.col("prevailing_wage").isNull(), 1).otherwise(0)).alias("missing_wage"),
        F.sum(
            F.when(F.col("lon").isNull() | F.col("lat").isNull(), 1).otherwise(0)
        ).alias("missing_coordinates"),
        F.sum(F.when(F.col("case_status") == "CERTIFIED", 1).otherwise(0)).alias("certified_all"),
        F.sum(F.when(F.col("case_status") == "DENIED", 1).otherwise(0)).alias("denied_all"),
    )


def _build_yearly_summary(clean: DataFrame) -> DataFrame:
    yearly = (
        clean.filter(F.col("year").isNotNull())
        .groupBy("year")
        .agg(
            F.count(F.lit(1)).alias("total_petitions"),
            F.sum(F.when(F.col("case_status") == "CERTIFIED", 1).otherwise(0)).alias("certified_count"),
            F.sum(
                F.when(F.col("case_status") == "CERTIFIED-WITHDRAWN", 1).otherwise(0)
            ).alias("certified_withdrawn_count"),
            F.sum(F.when(F.col("case_status") == "DENIED", 1).otherwise(0)).alias("denied_count"),
            F.sum(F.when(F.col("case_status") == "WITHDRAWN", 1).otherwise(0)).alias("withdrawn_count"),
            F.sum(
                F.when(F.col("prevailing_wage") > 0, 1).otherwise(0)
            ).alias("valid_wage_records"),
            F.avg(
                F.when(F.col("prevailing_wage") > 0, F.col("prevailing_wage"))
            ).alias("average_prevailing_wage"),
            F.expr(
                "percentile_approx(" 
                "CASE WHEN prevailing_wage > 0 THEN prevailing_wage END, "
                "0.5, 10000)"
            ).alias("median_prevailing_wage"),
        )
        .withColumn(
            "certified_share",
            F.when(
                F.col("total_petitions") > 0,
                F.col("certified_count") / F.col("total_petitions"),
            ),
        )
        .select(
            "year",
            "total_petitions",
            "certified_count",
            "certified_withdrawn_count",
            "denied_count",
            "withdrawn_count",
            "certified_share",
            "valid_wage_records",
            "average_prevailing_wage",
            "median_prevailing_wage",
        )
        .orderBy("year")
    )
    return yearly


def _build_status_by_year(clean: DataFrame) -> DataFrame:
    return (
        clean.filter(F.col("year").isNotNull())
        .withColumn("case_status", F.coalesce(F.col("case_status"), F.lit("UNKNOWN")))
        .groupBy("year", "case_status")
        .agg(F.count(F.lit(1)).alias("petition_count"))
        .orderBy("year", F.desc("petition_count"))
    )


def _build_top_employers(clean: DataFrame) -> DataFrame:
    grouped = (
        clean.filter(F.col("employer_name").isNotNull() & (F.trim("employer_name") != ""))
        .groupBy("employer_name")
        .agg(
            F.count(F.lit(1)).alias("total_petitions"),
            F.sum(F.when(F.col("case_status") == "CERTIFIED", 1).otherwise(0)).alias("certified_count"),
            F.sum(F.when(F.col("case_status") == "DENIED", 1).otherwise(0)).alias("denied_count"),
        )
        .withColumn(
            "certified_share",
            F.when(
                F.col("total_petitions") > 0,
                F.col("certified_count") / F.col("total_petitions"),
            ),
        )
    )
    return grouped.orderBy(F.desc("total_petitions"), F.asc("employer_name")).limit(20)


def _build_top_job_titles(clean: DataFrame) -> DataFrame:
    return (
        clean.filter(F.col("job_title").isNotNull() & (F.trim("job_title") != ""))
        .groupBy("job_title")
        .agg(
            F.count(F.lit(1)).alias("total_petitions"),
            F.sum(F.when(F.col("case_status") == "CERTIFIED", 1).otherwise(0)).alias("certified_count"),
            F.sum(F.when(F.col("case_status") == "DENIED", 1).otherwise(0)).alias("denied_count"),
        )
        .orderBy(F.desc("total_petitions"), F.asc("job_title"))
        .limit(20)
    )


def _build_top_worksites(clean: DataFrame) -> DataFrame:
    return (
        clean.filter(F.col("worksite").isNotNull() & (F.trim("worksite") != ""))
        .groupBy("worksite")
        .agg(F.count(F.lit(1)).alias("total_petitions"))
        .orderBy(F.desc("total_petitions"), F.asc("worksite"))
        .limit(15)
    )


def _validate_outputs(overview: DataFrame, yearly: DataFrame) -> None:
    overview_row = overview.first().asDict()
    yearly_total = yearly.agg(F.sum("total_petitions").alias("total")).first()["total"] or 0
    year_2011 = (
        yearly.filter(F.col("year") == 2011)
        .select("total_petitions")
        .first()
    )
    year_2011_total = year_2011["total_petitions"] if year_2011 else 0

    print("\nDATA VALIDATION")
    print("-" * 55)
    for key in [
        "total_dataset_records",
        "records_with_year",
        "records_missing_year",
        "distinct_years",
        "earliest_year",
        "latest_year",
        "missing_case_status",
        "missing_wage",
        "missing_coordinates",
        "certified_all",
        "denied_all",
    ]:
        print(f"{key}: {overview_row.get(key)}")
    print(f"yearly_summary_total: {yearly_total}")
    print(f"year_2011_total: {year_2011_total}")

    checks = {
        "total_dataset_records": (overview_row["total_dataset_records"], EXPECTED_TOTAL_ROWS),
        "records_with_year": (overview_row["records_with_year"], EXPECTED_ROWS_WITH_YEAR),
        "yearly_summary_total": (yearly_total, EXPECTED_ROWS_WITH_YEAR),
        "year_2011_total": (year_2011_total, EXPECTED_YEARLY_2011),
    }

    failed = []
    for name, (actual, expected) in checks.items():
        if actual != expected:
            failed.append(f"{name}: expected {expected:,}, got {actual:,}")

    if failed:
        raise RuntimeError(
            "PySpark validation did not match the supplied BigQuery baseline:\n- "
            + "\n- ".join(failed)
        )

    print("\nSUCCESS: row counts and year totals match the BigQuery baseline.")


def main() -> None:
    if not RAW_PATH.exists():
        raise FileNotFoundError(
            f"Source dataset not found: {RAW_PATH}\n"
            "Expected file: data/raw/h1b_visa/h1b_kaggle.csv"
        )

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # The active .venv is already first on PATH in the activated PowerShell.
    # Use the command name instead of an absolute Windows path containing
    # spaces (e.g. "SEMESTER 7") so Spark worker launch scripts can resolve it.
    os.environ["PYSPARK_PYTHON"] = "python"
    os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

    spark = (
        SparkSession.builder
        .appName("H1B-Visa-PySpark-Analytics")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("WARN")
        print("=" * 65)
        print("H-1B VISA PETITIONS - PYSPARK ANALYTICS PIPELINE")
        print("=" * 65)
        print(f"Spark version : {spark.version}")
        print(f"Python        : {sys.version.split()[0]}")
        print(f"Source        : {RAW_PATH}")
        print(f"Output        : {OUTPUT_DIR}")

        clean = _build_clean_dataframe(spark).persist(StorageLevel.MEMORY_AND_DISK)
        print("Materializing cleaned dataset for reuse...")
        materialized_rows = clean.count()
        print(f"Rows read by Spark: {materialized_rows:,}")

        # Build compact analytics outputs. Only these aggregate results are
        # converted to Pandas for CSV export; the 3-million-row source is not.
        print("\nBuilding overview...")
        overview = _build_overview(clean)

        print("Building yearly summary...")
        yearly = _build_yearly_summary(clean)

        print("Building status by year...")
        status = _build_status_by_year(clean)

        print("Building top employers...")
        employers = _build_top_employers(clean)

        print("Building top job titles...")
        job_titles = _build_top_job_titles(clean)

        print("Building top worksites...")
        worksites = _build_top_worksites(clean)

        # Validate before saving files used by the dashboard.
        _validate_outputs(overview, yearly)

        print("\nWriting analytics CSV files...")
        _write_csv(overview, "overview.csv")
        _write_csv(yearly, "yearly_summary.csv")
        _write_csv(status, "status_by_year.csv")
        _write_csv(employers, "top_employers.csv")
        _write_csv(job_titles, "top_job_titles.csv")
        _write_csv(worksites, "top_worksites.csv")

        print("\n" + "=" * 65)
        print("PIPELINE COMPLETED SUCCESSFULLY")
        print("=" * 65)

    finally:
        try:
            if "clean" in locals():
                clean.unpersist(blocking=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
