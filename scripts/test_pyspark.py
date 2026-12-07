
import os
import sys

from pyspark.sql import SparkSession


def main():
    # Gunakan interpreter Python dari virtual environment aktif.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder
        .appName("H1B-PySpark-Test")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")

        print("=" * 45)
        print("PYSPARK ENVIRONMENT TEST")
        print("=" * 45)

        print(f"Python executable : {sys.executable}")
        print(f"Spark version     : {spark.version}")
        print(f"Java version      : {spark._jvm.java.lang.System.getProperty('java.version')}")

        # Buat data percobaan kecil.
        sample_data = [
            (2011, 100),
            (2012, 200),
            (2013, 300),
        ]

        df = spark.createDataFrame(
            sample_data,
            ["year", "total_petitions"]
        )

        # Lakukan agregasi menggunakan Spark.
        result = (
            df.groupBy("year")
            .sum("total_petitions")
            .orderBy("year")
        )

        print("\nSample aggregation:")
        result.show()

        print("Spark row count:", result.count())
        print("\nSUCCESS: PySpark is running correctly.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
