from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_PATH = PROJECT_ROOT / "data" / "raw" / "h1b_visa" / "h1b_kaggle.csv"


def main() -> None:
    if not RAW_PATH.exists():
        raise FileNotFoundError(f"CSV tidak ditemukan: {RAW_PATH}")

    os.environ["PYSPARK_PYTHON"] = "python"
    os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

    spark = (
        SparkSession.builder
        .appName("H1B-Diagnose-Year-Parsing")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")
        print("=" * 72)
        print("DIAGNOSTIC: RAW YEAR VALUES IN H-1B CSV")
        print("=" * 72)
        print(f"Spark: {spark.version}")
        print(f"CSV  : {RAW_PATH}")

        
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


        print("\nDetected columns:")
        print(raw.columns)
        if "Unnamed: 0" not in raw.columns and len(raw.columns) == 11:
            raw = raw.withColumnRenamed(raw.columns[0], "source_index_raw")

        if "YEAR" not in raw.columns:
            raise ValueError(f"Kolom YEAR tidak ditemukan. Kolom: {raw.columns}")

        year_num = F.expr("try_cast(NULLIF(TRIM(`YEAR`), '') AS DOUBLE)")
        inspected = raw.withColumn("_year_numeric", year_num)

        print("\nDistinct raw YEAR values and counts:")
        (
            inspected.groupBy("YEAR", "_year_numeric")
            .count()
            .orderBy(F.col("_year_numeric").asc_nulls_first(), F.col("YEAR"))
            .show(100, truncate=False)
        )

        invalid = inspected.filter(
            F.col("_year_numeric").isNull()
            | (~F.col("_year_numeric").between(2011, 2016))
        )

        print("\nRows whose YEAR is null or outside 2011-2016 (first 50):")
        preferred = [
            c for c in [
                "source_index_raw", "_c0", "YEAR", "_year_numeric",
                "CASE_STATUS", "EMPLOYER_NAME", "SOC_NAME", "JOB_TITLE",
                "FULL_TIME_POSITION", "PREVAILING_WAGE", "WORKSITE", "lon", "lat"
            ] if c in inspected.columns
        ]
        invalid.select(*preferred).show(50, truncate=False, vertical=True)

        print("\nCounts:")
        print(f"Total rows: {inspected.count():,}")
        print(f"Invalid/out-of-range YEAR rows: {invalid.count():,}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
