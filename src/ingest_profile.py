
"""
NYC Pet Services Demand Analysis
Stage 2: Data Ingestion and Profiling

Load our raw datasets into Spark DataFrames and examine
their structure and quality before cleaning and analysis.
"""

from pathlib import Path
from pyspark.sql import SparkSession

RAW_DIR = Path("data/raw")
REPORTS_DIR = Path("reports")


def create_spark_session():
    """Set up Spark for local data processing."""

    # Use all available CPU cores for local Spark processing.
    # We can adjust this later when testing scalability.
    spark = (
        SparkSession.builder
        .appName("NYC Pet Services Demand Analysis")
        .master("local[*]")
        .getOrCreate()
    )

    # Reduce unnecessary console output while developing.
    spark.sparkContext.setLogLevel("WARN")

    return spark


def main():
    spark = create_spark_session()

    print("\nSpark initialized successfully")
    print(f"Spark version: {spark.version}")
    print(f"Spark master: {spark.sparkContext.master}")
    print(f"Default parallelism: {spark.sparkContext.defaultParallelism}")

    spark.stop()


if __name__ == "__main__":
    main()
