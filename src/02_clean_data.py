
"""
NYC Pet Services Demand Analysis
Stage 3: Data Cleaning

Clean and standardize our raw datasets before
aggregating and joining everything by ZIP code.
"""

from pathlib import Path
from pyspark.sql import functions as F

from ingest_profile import (
    create_spark_session,
    load_json_dataset,
    load_csv_dataset
)


RAW_DIR = Path("data/raw")
PROCESSED_DIR = Path("data/processed")


def standardize_zipcode(df):
    """Standardize ZIP codes across our datasets."""

    # Keep ZIP codes as strings to preserve leading zeros.
    df = df.withColumn(
        "zipcode",
        F.trim(F.col("zipcode"))
    )

    # Replace invalid ZIP codes with null.
    df = df.withColumn(
        "zipcode",
        F.when(
            F.col("zipcode").rlike(r"^[0-9]{5}$"),
            F.col("zipcode")
        ).otherwise(None)
    )

    return df


def clean_dog_licensing(df):
    """Clean the dog licensing dataset."""

    print("\nCleaning dog licensing data...")

    original_count = df.count()

    # Remove exact duplicate rows before changing any values.
    df = df.dropDuplicates()

    distinct_count = df.count()

    # Rename columns to make them easier to work with.
    df = (
        df
        .withColumnRenamed("animalbirth", "birth_year")
        .withColumnRenamed("animalgender", "gender")
        .withColumnRenamed("animalname", "dog_name")
        .withColumnRenamed("breedname", "breed")
        .withColumnRenamed("licenseissueddate", "license_issued")
        .withColumnRenamed("licenseexpireddate", "license_expired")
    )

    # Convert years and dates to their appropriate types.
    df = (
        df
        .withColumn(
            "birth_year",
            F.expr("try_cast(birth_year AS INT)")
        )
        .withColumn(
            "extract_year",
            F.expr("try_cast(extract_year AS INT)")
        )
        .withColumn(
            "license_issued",
            F.expr("try_cast(license_issued AS DATE)")
        )
        .withColumn(
            "license_expired",
            F.expr("try_cast(license_expired AS DATE)")
        )
    )

    df = standardize_zipcode(df)

    # ZIP codes are necessary for our geographic analysis.
    df = df.filter(F.col("zipcode").isNotNull())

    final_count = df.count()

    print(f"  Original records: {original_count:,}")
    print(f"  Exact duplicates removed: {original_count - distinct_count:,}")
    print(f"  Invalid/missing ZIPs removed: {distinct_count - final_count:,}")
    print(f"  Cleaned records: {final_count:,}")

    return df


def clean_dog_runs(df):
    """Clean the dog run dataset."""

    print("\nCleaning dog run data...")

    original_count = df.count()

    df = df.dropDuplicates()

    # Keep the columns relevant to our analysis.
    df = df.select(
        "objectid",
        "name",
        "borough",
        "zipcode",
        "dog_area_type",
        "featurestatus",
        "the_geom"
    )

    df = (
        df
        .withColumnRenamed("objectid", "facility_id")
        .withColumnRenamed("featurestatus", "status")
        .withColumnRenamed("the_geom", "geometry")
    )

    df = standardize_zipcode(df)

    # Standardize the facility status before filtering.
    df = df.withColumn(
        "status",
        F.lower(F.trim(F.col("status")))
    )

    # We are interested in facilities that are currently active.
    df = df.filter(F.col("status") == "active")

    # Keep facilities with missing ZIPs for later spatial analysis.
    missing_zip_count = df.filter(
        F.col("zipcode").isNull()
    ).count()

    print(f"  Original records: {original_count:,}")
    print(f"  Active facility records: {df.count():,}")
    print(f"  Active records missing ZIPs: {missing_zip_count:,}")

    return df


def clean_census(df):
    """Clean and standardize Census demographic data."""

    print("\nCleaning Census data...")

    original_count = df.count()

    df = df.dropDuplicates()

    # Replace Census variable codes with descriptive names.
    df = (
        df
        .withColumnRenamed("NAME", "zcta_name")
        .withColumnRenamed("B01003_001E", "population")
        .withColumnRenamed("B11001_001E", "households")
        .withColumnRenamed(
            "B19013_001E",
            "median_household_income"
        )
        .withColumnRenamed(
            "zip code tabulation area",
            "zipcode"
        )
    )

    df = standardize_zipcode(df)

    numeric_columns = [
        "population",
        "households",
        "median_household_income"
    ]

    for column in numeric_columns:

        # Convert demographic estimates to numerical values.
        df = df.withColumn(
            column,
            F.expr(f"try_cast({column} AS LONG)")
        )

        # Negative Census values can indicate missing estimates.
        df = df.withColumn(
            column,
            F.when(
                F.col(column) >= 0,
                F.col(column)
            ).otherwise(None)
        )

    df = df.filter(F.col("zipcode").isNotNull())

    # Keep nationwide records until we define our NYC study area.
    print(f"  Original records: {original_count:,}")
    print(f"  Cleaned records: {df.count():,}")

    return df


def save_cleaned_dataset(df, dataset_name):
    """Save a cleaned dataset for the next pipeline stage."""

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    output_path = PROCESSED_DIR / dataset_name

    # Parquet preserves data types and supports efficient Spark reads.
    df.write.mode("overwrite").parquet(
        output_path.resolve().as_uri()
    )

    print(f"\nSaved cleaned dataset to: {output_path}")


def main():
    spark = create_spark_session()

    try:
        # Load our raw datasets using the existing ingestion functions.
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

        # Clean each dataset independently.
        cleaned_licensing = clean_dog_licensing(dog_licensing)
        cleaned_runs = clean_dog_runs(dog_runs)
        cleaned_census = clean_census(census)

        datasets = {
            "dog_licensing": cleaned_licensing,
            "dog_runs": cleaned_runs,
            "census": cleaned_census
        }

        # Inspect and save our cleaned datasets.
        for dataset_name, df in datasets.items():

            print("\n" + "=" * 60)
            print(f"Cleaned dataset: {dataset_name}")
            print("=" * 60)

            df.printSchema()
            df.show(5, truncate=30)

            save_cleaned_dataset(df, dataset_name)

        print("\nData cleaning completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
