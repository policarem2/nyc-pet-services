
"""
NYC Pet Services Demand Analysis
Stage 2: Data Ingestion and Profiling

Load our raw datasets into Spark DataFrames and examine
their structure and quality before cleaning and analysis.
"""

import json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


RAW_DIR = Path("data/raw")
REPORTS_DIR = Path("reports")


def create_spark_session():
    """Set up Spark for local data processing."""

    spark = (
        SparkSession.builder
        .appName("NYC Pet Services Demand Analysis")
        .master("local[*]")
        .config(
            "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version",
            "2"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def load_json_dataset(spark, dataset_name):
    """Load JSON batch files into a Spark DataFrame."""

    dataset_path = RAW_DIR / dataset_name

    # Locate our batch files before passing them to Spark.
    # Search subfolders too, since 311 is stored by year.
    files = sorted(dataset_path.rglob("*.json"))

    if not files:
        raise FileNotFoundError(
            f"No JSON files found in {dataset_path}"
        )

    file_paths = [file.resolve().as_uri() for file in files]

    print(f"\nLoading {dataset_name}: {len(files)} JSON files")

    # Each batch contains a JSON array of records.
    df = (
        spark.read
        .option("multiLine", True)
        .json(file_paths)
    )

    return df


def load_csv_dataset(spark, file_path):
    """Load a CSV file into a Spark DataFrame."""

    # Keep columns as strings for now so ZIP codes
    # and other identifiers don't lose leading zeros.
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(file_path))
    )

    return df


def inspect_dataset(df, dataset_name):
    """Examine the basic structure of a dataset."""

    print("\n" + "=" * 60)
    print(f"Dataset: {dataset_name}")
    print("=" * 60)

    record_count = df.count()
    column_count = len(df.columns)
    partition_count = df.rdd.getNumPartitions()

    print(f"Record count: {record_count:,}")
    print(f"Column count: {column_count}")
    print(f"Partitions: {partition_count}")

    print("\nSchema:")
    df.printSchema()

    print("\nSample records:")
    df.show(5, truncate=30)

    # Store the basic dataset information for our report.
    return {
        "record_count": record_count,
        "column_count": column_count,
        "partition_count": partition_count,
        "schema": dict(df.dtypes)
    }

def profile_missing_values(df, dataset_name):
    """Count missing values in each column."""

    print(f"\nMissing values: {dataset_name}")

    # Count null values across all columns in one aggregation.
    null_counts = df.select([
        F.count(
            F.when(F.col(column).isNull(), 1)
        ).alias(column)
        for column in df.columns
    ])

    # Only collect the aggregated results, not the entire dataset.
    results = null_counts.collect()[0].asDict()

    for column, count in results.items():
        print(f"  {column}: {count:,}")

    return results

def profile_duplicates(df, record_count, dataset_name):
    """Identify exact duplicate records."""

    print(f"\nDuplicate records: {dataset_name}")

    # Compare the original count with the distinct row count.
    distinct_count = df.distinct().count()
    duplicate_count = record_count - distinct_count

    duplicate_percentage = (
        duplicate_count / record_count * 100
        if record_count > 0 else 0
    )

    print(f"  Original records: {record_count:,}")
    print(f"  Distinct records: {distinct_count:,}")
    print(f"  Duplicate records: {duplicate_count:,}")
    print(f"  Duplicate percentage: {duplicate_percentage:.2f}%")

    return {
        "distinct_count": distinct_count,
        "duplicate_count": duplicate_count,
        "duplicate_percentage": round(duplicate_percentage, 2)
    }

def profile_dataset(df, dataset_name):
    """Run all profiling steps for a dataset."""

    profile = inspect_dataset(df, dataset_name)

    profile["missing_values"] = profile_missing_values(
        df, dataset_name
    )

    profile["duplicates"] = profile_duplicates(
        df,
        profile["record_count"],
        dataset_name
    )

    return profile

def save_profile_report(report):
    """Save our profiling results to a JSON file."""

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    output_path = REPORTS_DIR / "profile_report.json"

    with open(output_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4)

    print(f"\nProfiling report saved to: {output_path}")


def main():
    spark = create_spark_session()

    try:
        print("\nSpark initialized successfully")
        print(f"Spark version: {spark.version}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(
            f"Default parallelism: "
            f"{spark.sparkContext.defaultParallelism}"
        )

        # Load all six datasets used in our analysis.
        dog_licensing = load_json_dataset(
            spark, "dog_licensing"
        )

        dog_runs = load_json_dataset(
            spark, "dog_runs"
        )

        census = load_csv_dataset(
            spark,
            RAW_DIR / "census" / "acs_2024.csv"
        )

        complaints = load_json_dataset(
            spark, "311"
        )

        nyc_zctas = load_json_dataset(
            spark, "nyc_zctas"
        )

        osm_services = load_json_dataset(
            spark, "osm_pet_services"
        )

        # Exclude nested OSM tags from profiling since
        # we only use the extracted service attributes.
        osm_services = osm_services.drop("tags")

        # Store our datasets so we can profile them in a loop.
        datasets = {
            "dog_licensing": dog_licensing,
            "dog_runs": dog_runs,
            "census": census,
            "311_complaints": complaints,
            "nyc_zctas": nyc_zctas,
            "osm_pet_services": osm_services
        }

        report = {}

        # Run the same profiling steps for each dataset.
        for dataset_name, df in datasets.items():
            report[dataset_name] = profile_dataset(
                df, dataset_name
            )

        save_profile_report(report)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()