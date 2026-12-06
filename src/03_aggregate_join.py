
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

REFERENCE_DATE = "2025-12-31"

# Fields that together describe one dog. The licensing data has
# no dog ID, so we use these to spot early renewals that leave
# two licenses active for the same dog on our reference date.
DOG_IDENTITY_COLUMNS = [
    "dog_name",
    "gender",
    "birth_year",
    "breed",
    "zipcode"
]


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

    # An early renewal creates a second license that overlaps
    # the old one, so keep one active license per dog.
    active = active.dropDuplicates(DOG_IDENTITY_COLUMNS)

    dog_count = active.count()

    print(f"  Reference date: {REFERENCE_DATE}")
    print(f"  Active records: {active_count:,}")
    print(f"  Distinct active records: {distinct_count:,}")
    print(
        f"  Repeated records removed: "
        f"{active_count - distinct_count:,}"
    )
    print(
        f"  Overlapping renewals removed: "
        f"{distinct_count - dog_count:,}"
    )
    print(f"  Likely distinct licensed dogs: {dog_count:,}")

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


def aggregate_311_complaints(df):
    """Aggregate animal-related complaints by ZIP code."""

    print("\nAggregating 311 complaints...")

    original_count = df.count()

    # Keep complaints with valid ZIPs for our geographic analysis.
    # Records without ZIPs are still preserved in the cleaned data.
    valid_complaints = df.filter(
        F.col("zipcode").isNotNull()
    )

    valid_count = valid_complaints.count()

    print(f"Total complaints: {original_count:,}")
    print(f"Complaints with valid ZIPs: {valid_count:,}")
    print(
        f"Complaints without valid ZIPs: "
        f"{original_count - valid_count:,}"
    )

    # Calculate total and category-specific counts in one aggregation.
    aggregated = (
        valid_complaints
        .groupBy("zipcode")
        .agg(
            F.count("*").alias("animal_complaint_count"),

            F.sum(
                F.when(
                    F.col("complaint_category") == "animal_welfare",
                    1
                ).otherwise(0)
            ).alias("animal_welfare_complaints"),

            F.sum(
                F.when(
                    F.col("complaint_category") == "dog_community",
                    1
                ).otherwise(0)
            ).alias("dog_community_complaints"),

            F.sum(
                F.when(
                    F.col("complaint_category") == "facility_commercial",
                    1
                ).otherwise(0)
            ).alias("facility_complaints"),

            F.sum(
                F.when(
                    F.col("complaint_category") == "animal_sanitation",
                    1
                ).otherwise(0)
            ).alias("animal_sanitation_complaints"),

            F.sum(
                F.when(
                    F.col("complaint_category") == "general_animal",
                    1
                ).otherwise(0)
            ).alias("general_animal_complaints")
        )
    )

    # Check that our category counts add up to the total for each ZIP.
    category_total = (
        F.col("animal_welfare_complaints") +
        F.col("dog_community_complaints") +
        F.col("facility_complaints") +
        F.col("animal_sanitation_complaints") +
        F.col("general_animal_complaints")
    )

    inconsistent_rows = aggregated.filter(
        F.col("animal_complaint_count") != category_total
    ).count()

    if inconsistent_rows > 0:
        raise ValueError("Complaint category totals do not match.")

    validate_unique_zipcodes(aggregated, "311 complaints")

    print(f"Aggregated ZIP codes: {aggregated.count():,}")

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



def join_datasets(
    nyc_zctas,
    licensing,
    facilities,
    census,
    complaints
):
    """Join all aggregated datasets using NYC ZIP codes."""

    print("\nJoining datasets...")

    # Check which ZIPs fall outside our official study area.
    study_zipcodes = nyc_zctas.select("zipcode")

    outside_licensing = licensing.join(
        study_zipcodes, "zipcode", "left_anti"
    )

    outside_facilities = facilities.join(
        study_zipcodes, "zipcode", "left_anti"
    )

    outside_complaints = complaints.join(
        study_zipcodes, "zipcode", "left_anti"
    )

    print(
        f"Licensing ZIPs outside study area: "
        f"{outside_licensing.count():,}"
    )

    print(
        f"Facility ZIPs outside study area: "
        f"{outside_facilities.count():,}"
    )

    print(
        f"Complaint ZIPs outside study area: "
        f"{outside_complaints.count():,}"
    )

    excluded_complaints = (
        outside_complaints
        .agg(F.sum("animal_complaint_count"))
        .first()[0]
    ) or 0

    print(
        f"Complaints outside study area: "
        f"{excluded_complaints:,}"
    )

    # Use our official NYC ZCTAs as the geographic foundation.
    # Left joins preserve every ZIP in our study area.
    integrated = (
        nyc_zctas
        .join(licensing, "zipcode", "left")
        .join(facilities, "zipcode", "left")
        .join(census, "zipcode", "left")
        .join(complaints, "zipcode", "left")
    )

    # Missing count values mean no matching records were found.
    # Missing demographic values should remain null.
    count_columns = [
        "active_license_records",
        "dog_facility_count",
        "animal_complaint_count",
        "animal_welfare_complaints",
        "dog_community_complaints",
        "facility_complaints",
        "animal_sanitation_complaints",
        "general_animal_complaints"
    ]

    integrated = integrated.fillna(
        0, subset=count_columns
    )

    return integrated




def calculate_initial_metrics(df):
    """Calculate normalized metrics for comparing ZIP codes."""

    print("\nCalculating initial metrics...")

    # Normalize counts so we can compare areas with different
    # population sizes and numbers of licensing records.
    df = (
        df
        .withColumn(
            "licenses_per_1000_residents",
            F.when(
                F.col("population") > 0,
                F.round(
                    F.col("active_license_records") /
                    F.col("population") * 1000,
                    2
                )
            )
        )
        .withColumn(
            "facilities_per_1000_licenses",
            F.when(
                F.col("active_license_records") > 0,
                F.round(
                    F.col("dog_facility_count") /
                    F.col("active_license_records") * 1000,
                    2
                )
            )
        )
        .withColumn(
            "complaints_per_1000_residents",
            F.when(
                F.col("population") > 0,
                F.round(
                    F.col("animal_complaint_count") /
                    F.col("population") * 1000,
                    2
                )
            )
        )
        .withColumn(
            "complaints_per_1000_licenses",
            F.when(
                F.col("active_license_records") > 0,
                F.round(
                    F.col("animal_complaint_count") /
                    F.col("active_license_records") * 1000,
                    2
                )
            )
        )
    )

    return df




def validate_integrated_dataset(df, expected_count):
    """Check the structure and totals of our integrated dataset."""

    print("\nValidating integrated dataset...")

    actual_count = df.count()

    validate_unique_zipcodes(df, "integrated dataset")

    if actual_count != expected_count:
        raise ValueError(
            "Integrated dataset has an unexpected number of ZIPs."
        )

    print(f"Expected ZIP codes: {expected_count:,}")
    print(f"Actual ZIP codes: {actual_count:,}")
    print(f"Total columns: {len(df.columns):,}")

    # Check that complaint categories still add up after joining.
    category_total = (
        F.col("animal_welfare_complaints") +
        F.col("dog_community_complaints") +
        F.col("facility_complaints") +
        F.col("animal_sanitation_complaints") +
        F.col("general_animal_complaints")
    )

    inconsistent_rows = df.filter(
        F.col("animal_complaint_count") != category_total
    ).count()

    if inconsistent_rows > 0:
        raise ValueError("Integrated complaint totals do not match.")

    # Inspect totals across our entire study area.
    print("\nIntegrated dataset totals:")

    df.agg(
        F.sum("active_license_records").alias("total_licenses"),
        F.sum("dog_facility_count").alias("total_facilities"),
        F.sum("animal_complaint_count").alias("total_complaints")
    ).show(truncate=False)

    print("\nMissing demographic values:")

    for column in [
        "population",
        "households",
        "median_household_income"
    ]:
        missing = df.filter(F.col(column).isNull()).count()
        print(f"{column}: {missing:,}")

    zero_population = df.filter(
        F.col("population") == 0
    ).count()

    print(f"ZIP codes with zero population: {zero_population:,}")

    print("\nTop ZIP codes by active licensing records:")

    (
        df.select(
            "zipcode",
            "active_license_records",
            "population",
            "dog_facility_count",
            "animal_complaint_count",
            "licenses_per_1000_residents"
        )
        .orderBy(F.desc("active_license_records"))
        .show(20, truncate=False)
    )

    print("\nTop ZIP codes by animal complaints:")

    (
        df.select(
            "zipcode",
            "animal_complaint_count",
            "animal_welfare_complaints",
            "dog_community_complaints",
            "population",
            "complaints_per_1000_residents"
        )
        .orderBy(F.desc("animal_complaint_count"))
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
        # Load our cleaned Parquet datasets.
        dog_licensing = load_processed_dataset(
            spark, "dog_licensing"
        )

        dog_runs = load_processed_dataset(
            spark, "dog_runs"
        )

        census = load_processed_dataset(
            spark, "census"
        )

        complaints = load_processed_dataset(
            spark, "311_complaints"
        )

        # Load the official NYC geographic reference dataset.
        nyc_zctas = load_json_dataset(
            spark, "nyc_zctas"
        )

        # Prepare each dataset for ZIP-level integration.
        nyc_zctas = prepare_nyc_zctas(nyc_zctas)

        aggregated_licensing = aggregate_dog_licensing(
            dog_licensing
        )

        aggregated_facilities = aggregate_dog_facilities(
            dog_runs
        )

        aggregated_complaints = aggregate_311_complaints(
            complaints
        )

        census = prepare_census(census)

        # Combine all datasets using our geographic reference.
        integrated = join_datasets(
            nyc_zctas,
            aggregated_licensing,
            aggregated_facilities,
            census,
            aggregated_complaints
        )

        integrated = calculate_initial_metrics(integrated)

        # Cache the integrated data since we use it for
        # validation, inspection, and multiple output formats.
        integrated.cache()

        validate_integrated_dataset(
            integrated,
            nyc_zctas.count()
        )

        print("\nFinal integrated dataset schema:")
        integrated.printSchema()

        save_integrated_dataset(integrated)

        integrated.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
