
"""
NYC Pet Services Demand Analysis
Stage 4: Data Aggregation and Integration

Aggregate our cleaned datasets by ZIP code and combine
them into one geographic dataset for further analysis.
"""

from pathlib import Path
from pyspark.sql import functions as F

from ingest_profile import (
    create_spark_session,
    load_json_dataset
)


PROCESSED_DIR = Path("data/processed")
FINAL_DIR = Path("data/final")

REFERENCE_DATE = "2024-12-31"


def load_processed_dataset(spark, dataset_name):
    """Load a previously cleaned Parquet dataset."""

    path = PROCESSED_DIR / dataset_name

    print(f"\nLoading cleaned dataset: {dataset_name}")

    return spark.read.parquet(
        path.resolve().as_uri()
    )


def prepare_nyc_zctas(df):
    """Prepare the geographic foundation of our analysis."""

    print("\nPreparing NYC geographic reference...")

    # Rename geographic fields to make them easier to use.
    df = df.select(
        F.trim(F.col("zcta5")).alias("zipcode"),
        F.col("arealand").alias("land_area"),
        F.col("areawater").alias("water_area"),
        F.col("centlat").alias("latitude"),
        F.col("centlon").alias("longitude"),
        F.col("intptlat").alias("internal_latitude"),
        F.col("intptlon").alias("internal_longitude")
    )

    # Convert area and coordinate values to numeric types.
    numeric_columns = [
        "land_area",
        "water_area",
        "latitude",
        "longitude",
        "internal_latitude",
        "internal_longitude"
    ]

    for column in numeric_columns:
        df = df.withColumn(
            column,
            F.expr(f"try_cast({column} AS DOUBLE)")
        )

    df = df.filter(
        F.col("zipcode").rlike(r"^[0-9]{5}$")
    )

    df = df.dropDuplicates()

    # Each ZIP should appear only once before joining.
    validate_unique_zipcodes(df, "NYC ZCTAs")

    print(f"  NYC ZCTAs: {df.count():,}")

    return df


def aggregate_dog_licensing(df):
    """Calculate active licensing records by ZIP code."""

    print("\nAggregating dog licensing data...")

    reference_date = F.to_date(
        F.lit(REFERENCE_DATE)
    )

    # Only include licenses valid on our reference date.
    active = df.filter(
        (F.col("license_issued") <= reference_date)
        & (F.col("license_expired") >= reference_date)
    )

    active_count = active.count()

    # Remove repeated records across extraction years.
    # These are licensing records, not necessarily unique dogs.
    active = active.drop("extract_year").dropDuplicates()

    distinct_count = active.count()

    print(f"  Reference date: {REFERENCE_DATE}")
    print(f"  Active records: {active_count:,}")
    print(f"  Distinct active records: {distinct_count:,}")
    print(
        f"  Repeated records removed: "
        f"{active_count - distinct_count:,}"
    )

    # Spark groups records by ZIP across its partitions.
    aggregated = (
        active
        .groupBy("zipcode")
        .agg(
            F.count("*").alias("active_license_records")
        )
    )

    print(f"  Aggregated ZIP codes: {aggregated.count():,}")

    return aggregated


def aggregate_dog_facilities(df):
    """Count active dog recreation facilities by ZIP."""

    print("\nAggregating dog facility data...")

    # Facilities without ZIP codes cannot be joined yet.
    missing_zip_count = df.filter(
        F.col("zipcode").isNull()
    ).count()

    valid = df.filter(
        F.col("zipcode").isNotNull()
    )

    # Count distinct facility identifiers within each ZIP.
    aggregated = (
        valid
        .groupBy("zipcode")
        .agg(
            F.countDistinct("facility_id")
            .alias("dog_facility_count")
        )
    )

    print(
        f"  Facilities missing ZIP codes: "
        f"{missing_zip_count:,}"
    )

    print(f"  Aggregated ZIP codes: {aggregated.count():,}")

    return aggregated


def prepare_census(df):
    """Select demographic information for our joins."""

    print("\nPreparing Census data...")

    df = df.select(
        "zipcode",
        "population",
        "households",
        "median_household_income"
    )

    validate_unique_zipcodes(df, "Census")

    return df


def validate_unique_zipcodes(df, dataset_name):
    """Make sure a dataset has only one row per ZIP."""

    duplicate_zips = (
        df
        .groupBy("zipcode")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_zips > 0:
        raise ValueError(
            f"{dataset_name} contains "
            f"{duplicate_zips} repeated ZIP codes."
        )


def join_datasets(nyc_zctas, licensing, facilities, census):
    """Combine our datasets using NYC ZIP codes."""

    print("\nJoining datasets...")

    # Check how many records fall outside our study area.
    unmatched_licensing = licensing.join(
        nyc_zctas.select("zipcode"),
        on="zipcode",
        how="left_anti"
    )

    unmatched_facilities = facilities.join(
        nyc_zctas.select("zipcode"),
        on="zipcode",
        how="left_anti"
    )

    print(
        f"  Licensing ZIPs outside study area: "
        f"{unmatched_licensing.count():,}"
    )

    print(
        f"  Facility ZIPs outside study area: "
        f"{unmatched_facilities.count():,}"
    )

    # Left joins preserve every ZIP in our NYC reference.
    integrated = (
        nyc_zctas
        .join(licensing, on="zipcode", how="left")
        .join(facilities, on="zipcode", how="left")
        .join(census, on="zipcode", how="left")
    )

    # Missing counts mean no matching records were observed.
    # Missing demographic estimates should remain null.
    integrated = integrated.fillna(
        0,
        subset=[
            "active_license_records",
            "dog_facility_count"
        ]
    )

    return integrated


def calculate_initial_metrics(df):
    """Calculate preliminary normalized demand metrics."""

    print("\nCalculating initial demand metrics...")

    # Normalize licensing counts by population so we can
    # compare neighborhoods of different sizes.
    df = df.withColumn(
        "licenses_per_1000_residents",
        F.when(
            F.col("population") > 0,
            F.round(
                F.col("active_license_records")
                / F.col("population") * 1000,
                2
            )
        )
    )

    # Compare observed recreational facilities with
    # the number of active licensing records.
    df = df.withColumn(
        "facilities_per_1000_licenses",
        F.when(
            F.col("active_license_records") > 0,
            F.round(
                F.col("dog_facility_count")
                / F.col("active_license_records") * 1000,
                2
            )
        )
    )

    return df


def validate_integrated_dataset(df, expected_count):
    """Check the quality of our joined dataset."""

    print("\nValidating integrated dataset...")

    record_count = df.count()

    validate_unique_zipcodes(df, "Integrated dataset")

    if record_count != expected_count:
        raise ValueError(
            "The joined dataset does not match "
            "our geographic reference count."
        )

    print(f"  Total NYC ZIP codes: {record_count:,}")

    print("\nIntegrated totals:")

    df.agg(
        F.sum("active_license_records")
        .alias("total_active_licenses"),

        F.sum("dog_facility_count")
        .alias("total_dog_facilities"),

        F.count(
            F.when(F.col("population").isNull(), 1)
        ).alias("missing_population"),

        F.count(
            F.when(F.col("households").isNull(), 1)
        ).alias("missing_households"),

        F.count(
            F.when(
                F.col("median_household_income").isNull(),
                1
            )
        ).alias("missing_income"),

        F.count(
            F.when(F.col("population") == 0, 1)
        ).alias("zero_population")

    ).show(truncate=False)

    print("\nTop 20 ZIP codes by active licensing records:")

    (
        df.select(
            "zipcode",
            "active_license_records",
            "population",
            "dog_facility_count",
            "licenses_per_1000_residents"
        )
        .orderBy(F.desc("active_license_records"))
        .show(20, truncate=False)
    )


def save_integrated_dataset(df):
    """Save our integrated dataset for later analysis."""

    FINAL_DIR.mkdir(parents=True, exist_ok=True)

    parquet_path = FINAL_DIR / "nyc_zip_integrated"

    df.write.mode("overwrite").parquet(
        parquet_path.resolve().as_uri()
    )

    print(f"\nSaved Parquet dataset to: {parquet_path}")

    # The integrated dataset is small enough to export
    # as a single CSV for Tableau.
    csv_path = FINAL_DIR / "nyc_zip_preliminary_csv"

    (
        df
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(csv_path.resolve().as_uri())
    )

    print(f"Saved preliminary CSV to: {csv_path}")


def main():
    spark = create_spark_session()

    try:
        # Load our cleaned datasets from the previous stage.
        licensing = load_processed_dataset(
            spark, "dog_licensing"
        )

        facilities = load_processed_dataset(
            spark, "dog_runs"
        )

        census = load_processed_dataset(
            spark, "census"
        )

        # Load the official geographic reference.
        nyc_zctas = load_json_dataset(
            spark, "nyc_zctas"
        )

        # Prepare each dataset for ZIP-level integration.
        nyc_zctas = prepare_nyc_zctas(nyc_zctas)

        licensing = aggregate_dog_licensing(licensing)

        facilities = aggregate_dog_facilities(facilities)

        census = prepare_census(census)

        # Join the datasets and calculate preliminary metrics.
        integrated = join_datasets(
            nyc_zctas,
            licensing,
            facilities,
            census
        )

        integrated = calculate_initial_metrics(integrated)

        # Cache the small integrated dataset since we will
        # use it multiple times for validation and export.
        integrated = integrated.cache()

        validate_integrated_dataset(
            integrated,
            nyc_zctas.count()
        )

        print("\nFinal integrated schema:")
        integrated.printSchema()

        save_integrated_dataset(integrated)

        integrated.unpersist()

        print("\nData aggregation completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
