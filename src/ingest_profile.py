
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

    spark.sparkContext.setLogLevel("WARN")

    return spark


def load_json_dataset(spark, dataset_name):
    """Load JSON batch files into a Spark DataFrame."""

    dataset_path = RAW_DIR / dataset_name

    # Locate our batch files before passing them to Spark.
    files = sorted(dataset_path.glob("*.json"))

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

    # Basic information about the DataFrame.
    print(f"Record count: {df.count():,}")
    print(f"Column count: {len(df.columns)}")
    print(f"Partitions: {df.rdd.getNumPartitions()}")

    print("\nSchema:")
    df.printSchema()

    print("\nSample records:")
    df.show(5, truncate=30)


def main():
    spark = create_spark_session()

    try:
        print("\nSpark initialized successfully")
        print(f"Spark version: {spark.version}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(f"Default parallelism: {spark.sparkContext.defaultParallelism}")

        # Load our available datasets.
        dog_licensing = load_json_dataset(spark, "dog_licensing")
        dog_runs = load_json_dataset(spark, "dog_runs")

        census = load_csv_dataset(
            spark,
            RAW_DIR / "census" / "acs_2024.csv"
        )

        # Inspect each dataset before cleaning.
        inspect_dataset(dog_licensing, "Dog Licensing")
        inspect_dataset(dog_runs, "Dog Runs")
        inspect_dataset(census, "Census Demographics")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
