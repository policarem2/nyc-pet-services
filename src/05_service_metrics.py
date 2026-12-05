from pathlib import Path
from pyspark.sql import functions as F

from ingest_profile import create_spark_session


FINAL_DIR = Path("data/final")

MIN_LICENSE_RECORDS = 50

EXCLUDED_ZCTAS = ["07305"]


def load_final_dataset(spark, dataset_name):
    """Load one of our previously processed Parquet datasets."""

    path = FINAL_DIR / dataset_name

    if not path.exists():
        raise FileNotFoundError(
            f"Dataset not found: {path}"
        )

    print(f"\nLoading {dataset_name}...")

    df = spark.read.parquet(
        path.resolve().as_uri()
    )

    print(f"Records: {df.count():,}")
    print(f"Columns: {len(df.columns)}")

    return df


def aggregate_pet_services(spark, services):
    """Count mapped pet services within each ZCTA."""

    print("\nAggregating pet services by ZIP code...")

    # Register our DataFrame as a temporary view so
    # we can work with it using Spark SQL.
    services.createOrReplaceTempView("pet_services")

    # Count each type of service within its assigned ZCTA.
    # Services outside our study area are still useful
    # for proximity but shouldn't contribute to local counts.
    aggregated = spark.sql("""
        SELECT
            assigned_zipcode AS zipcode,

            SUM(
                CASE WHEN service_type = 'veterinary'
                THEN 1 ELSE 0 END
            ) AS veterinary_count,

            SUM(
                CASE WHEN service_type = 'pet_store'
                THEN 1 ELSE 0 END
            ) AS pet_store_count,

            SUM(
                CASE WHEN service_type = 'grooming'
                THEN 1 ELSE 0 END
            ) AS grooming_count,

            COUNT(*) AS total_pet_service_count

        FROM pet_services

        WHERE assigned_zipcode IS NOT NULL

        GROUP BY assigned_zipcode

        ORDER BY assigned_zipcode
    """)

    print(
        f"ZIP codes with mapped services: "
        f"{aggregated.count():,}"
    )

    print("\nService totals:")

    aggregated.agg(
        F.sum("veterinary_count").alias("veterinary"),
        F.sum("pet_store_count").alias("pet_stores"),
        F.sum("grooming_count").alias("grooming"),
        F.sum("total_pet_service_count").alias("total")
    ).show()

    return aggregated

def update_dog_facility_counts(integrated, dog_runs):
    """Count dog runs per ZIP, including recovered ZIPs."""

    facility_counts = (
        dog_runs
        .filter(F.col("zipcode").isNotNull())
        .groupBy("zipcode")
        .agg(
            F.countDistinct("facility_id")
            .alias("located_facility_count")
        )
    )

    updated = integrated.join(
        facility_counts,
        on="zipcode",
        how="left"
    )

    # Overwrite the existing columns so their position
    # in the exported datasets stays the same.
    updated = (
        updated
        .withColumn(
            "dog_facility_count",
            F.coalesce(
                F.col("located_facility_count"),
                F.lit(0)
            ).cast("long")
        )
        .withColumn(
            "facilities_per_1000_licenses",
            F.when(
                F.col("active_license_records") > 0,
                F.round(
                    F.col("dog_facility_count")
                    / F.col("active_license_records")
                    * 1000,
                    2
                )
            )
        )
        .drop("located_facility_count")
    )

    matched = updated.agg(
        F.sum("dog_facility_count")
    ).first()[0]

    print(f"\nDog facilities matched to study ZIPs: {matched:,}")

    return updated


def validate_unique_zipcodes(df, dataset_name):
    """Make sure each ZIP code only appears once."""

    duplicates = (
        df.groupBy("zipcode")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    missing = df.filter(
        F.col("zipcode").isNull()
    ).count()

    if duplicates > 0 or missing > 0:
        raise ValueError(
            f"{dataset_name} contains {duplicates} "
            f"duplicate ZIP groups and {missing} missing ZIPs."
        )

    print(f"{dataset_name}: ZIP validation passed.")

def join_service_datasets(integrated, service_counts, proximity):
    """Combine our existing data with the geospatial results."""

    print("\nJoining our service datasets...")

    validate_unique_zipcodes(
        integrated, "Integrated dataset"
    )

    validate_unique_zipcodes(
        service_counts, "Service counts"
    )

    validate_unique_zipcodes(
        proximity, "Service proximity"
    )

    # Check whether any service or proximity records
    # have ZIP codes outside our integrated dataset.
    outside_services = service_counts.join(
        integrated.select("zipcode"),
        on="zipcode",
        how="left_anti"
    ).count()

    outside_proximity = proximity.join(
        integrated.select("zipcode"),
        on="zipcode",
        how="left_anti"
    ).count()

    print(f"Unmatched service ZIPs: {outside_services}")
    print(f"Unmatched proximity ZIPs: {outside_proximity}")

    if outside_services > 0 or outside_proximity > 0:
        raise ValueError(
            "Unexpected ZIP codes found in geospatial results."
        )

    # Use our integrated dataset as the base so we
    # retain every geographic area in our study.
    joined = integrated.join(
        service_counts,
        on="zipcode",
        how="left"
    )

    joined = joined.join(
        proximity,
        on="zipcode",
        how="left"
    )

    # A missing service count means no mapped services
    # were assigned to that ZIP code.
    joined = joined.fillna(
        0,
        subset=[
            "veterinary_count",
            "pet_store_count",
            "grooming_count",
            "total_pet_service_count"
        ]
    )

    print(f"Joined records: {joined.count():,}")
    print(f"Joined columns: {len(joined.columns)}")

    return joined

def calculate_service_metrics(df):
    """Calculate service availability relative to demand."""

    print("\nCalculating service availability metrics...")

    service_types = [
        "veterinary",
        "pet_store",
        "grooming",
        "total_pet_service"
    ]

    for service in service_types:

        count_column = f"{service}_count"

        # Normalize service availability using our
        # active licensing records as a demand proxy.
        df = df.withColumn(
            f"{service}_per_1000_licenses",
            F.when(
                F.col("active_license_records") > 0,
                F.round(
                    F.col(count_column)
                    / F.col("active_license_records")
                    * 1000,
                    2
                )
            )
        )

        # Also normalize by population so we can
        # compare availability relative to residents.
        df = df.withColumn(
            f"{service}_per_10000_residents",
            F.when(
                F.col("population") > 0,
                F.round(
                    F.col(count_column)
                    / F.col("population")
                    * 10000,
                    2
                )
            )
        )

        # Flag areas with licensing demand but
        # no mapped services of this category.
        df = df.withColumn(
            f"{service}_availability_gap",
            F.when(
                (F.col("active_license_records") > 0)
                & (F.col(count_column) == 0),
                1
            ).otherwise(0)
        )

    return df

def validate_service_metrics(df, expected_count):
    """Check that our joins and calculations are consistent."""

    print("\nValidating our analytical dataset...")

    actual_count = df.count()

    validate_unique_zipcodes(
        df, "Analytical dataset"
    )

    if actual_count != expected_count:
        raise ValueError(
            f"Expected {expected_count} rows, "
            f"but found {actual_count}."
        )

    # Make sure our individual service counts add
    # up to the total service count for every ZIP.
    inconsistent_counts = df.filter(
        (
            F.col("veterinary_count")
            + F.col("pet_store_count")
            + F.col("grooming_count")
        ) != F.col("total_pet_service_count")
    ).count()

    if inconsistent_counts > 0:
        raise ValueError(
            "Inconsistent service totals found."
        )

    print(f"Total records: {actual_count:,}")
    print(f"Total columns: {len(df.columns)}")

    print("\nIntegrated service totals:")

    df.agg(
        F.sum("veterinary_count").alias("veterinary"),
        F.sum("pet_store_count").alias("pet_stores"),
        F.sum("grooming_count").alias("grooming"),
        F.sum("total_pet_service_count").alias("total")
    ).show()

    print("\nMissing proximity distances:")

    df.agg(
        F.count(
            F.when(
                F.col("nearest_veterinary_km").isNull(), 1
            )
        ).alias("veterinary"),

        F.count(
            F.when(
                F.col("nearest_pet_store_km").isNull(), 1
            )
        ).alias("pet_stores"),

        F.count(
            F.when(
                F.col("nearest_grooming_km").isNull(), 1
            )
        ).alias("grooming")
    ).show()

    print("\nAreas with potential availability gaps:")

    df.agg(
        F.sum(
            "veterinary_availability_gap"
        ).alias("veterinary"),

        F.sum(
            "pet_store_availability_gap"
        ).alias("pet_stores"),

        F.sum(
            "grooming_availability_gap"
        ).alias("grooming"),

        F.sum(
            "total_pet_service_availability_gap"
        ).alias("all_services")
    ).show()

    print("\nAreas with the most active licensing records:")

    df.select(
        "zipcode",
        "active_license_records",
        "veterinary_count",
        "pet_store_count",
        "grooming_count",
        "nearest_veterinary_km",
        "nearest_pet_store_km",
        "nearest_grooming_km"
    ).orderBy(
        F.col("active_license_records").desc()
    ).show(20)

    print("\nService metrics validation complete!")

def investigate_geographic_scope(df):
    """Explore geographic areas before ranking and clustering."""

    print("\nInvestigating geographic scope...")

    # Inspect ZIP codes that don't begin with 1.
    # This is an initial check, not a geographic filter.
    print("\nPotential out-of-state ZIP codes:")

    df.filter(
        ~F.col("zipcode").startswith("1")
    ).select(
        "zipcode",
        "population",
        "households",
        "active_license_records",
        "total_pet_service_count",
        "internal_latitude",
        "internal_longitude"
    ).show(50, truncate=False)

    print("\nPopulation and licensing coverage:")

    df.agg(
        F.count("*").alias("total_areas"),

        F.count(
            F.when(F.col("population") == 0, 1)
        ).alias("zero_population"),

        F.count(
            F.when(F.col("population").isNull(), 1)
        ).alias("missing_population"),

        F.count(
            F.when(F.col("active_license_records") == 0, 1)
        ).alias("zero_licenses"),

        F.count(
            F.when(F.col("median_household_income").isNull(), 1)
        ).alias("missing_income")
    ).show()

    # Examine different licensing thresholds before
    # deciding which areas should qualify for rankings.
    print("\nLicensing record distribution:")

    df.agg(
        F.count(
            F.when(F.col("active_license_records") >= 1, 1)
        ).alias("at_least_1"),

        F.count(
            F.when(F.col("active_license_records") >= 10, 1)
        ).alias("at_least_10"),

        F.count(
            F.when(F.col("active_license_records") >= 25, 1)
        ).alias("at_least_25"),

        F.count(
            F.when(F.col("active_license_records") >= 50, 1)
        ).alias("at_least_50"),

        F.count(
            F.when(F.col("active_license_records") >= 100, 1)
        ).alias("at_least_100")
    ).show()

    print("\nPopulation distribution:")

    df.select(
        "population",
        "active_license_records",
        "median_household_income"
    ).summary(
        "min",
        "25%",
        "50%",
        "75%",
        "max"
    ).show()

    # Look at areas that have recorded licensing
    # demand despite having no residential population.
    print("\nZero-population areas with licensing records:")

    df.filter(
        (F.col("population") == 0)
        & (F.col("active_license_records") > 0)
    ).select(
        "zipcode",
        "population",
        "active_license_records",
        "total_pet_service_count"
    ).show(50)

    residential = df.filter(
        F.col("population") > 0
    )

    print("\nResidential geographic areas:")
    print(f"Total residential areas: {residential.count()}")

    print("\nAvailability gaps in residential areas:")

    residential.agg(
        F.sum(
            "veterinary_availability_gap"
        ).alias("veterinary"),

        F.sum(
            "pet_store_availability_gap"
        ).alias("pet_stores"),

        F.sum(
            "grooming_availability_gap"
        ).alias("grooming"),

        F.sum(
            "total_pet_service_availability_gap"
        ).alias("all_services")
    ).show()

    print("\nGeographic scope investigation complete!")

def define_analytical_eligibility(df):
    """Identify areas suitable for our demand analysis."""

    print("\nDefining analytical eligibility...")

    # Keep all geographic areas in our dataset,
    # but identify the ones outside our analytical scope.
    df = df.withColumn(
        "within_study_scope",
        F.when(
            F.col("zipcode").isin(EXCLUDED_ZCTAS),
            0
        ).otherwise(1)
    )

    # Areas without a residential population
    # aren't suitable for our residential demand analysis.
    df = df.withColumn(
        "residential_area",
        F.when(
            F.col("population") > 0,
            1
        ).otherwise(0)
    )

    # Require a minimum number of licensing records
    # to reduce the influence of small denominators.
    df = df.withColumn(
        "sufficient_license_records",
        F.when(
            F.col("active_license_records")
            >= MIN_LICENSE_RECORDS,
            1
        ).otherwise(0)
    )

    # An area must meet all three conditions
    # to qualify for our service rankings.
    df = df.withColumn(
        "ranking_eligible",
        F.when(
            (F.col("within_study_scope") == 1)
            & (F.col("residential_area") == 1)
            & (F.col("sufficient_license_records") == 1),
            1
        ).otherwise(0)
    )

    # Record why an area was excluded so our
    # analytical decisions remain transparent.
    df = df.withColumn(
        "eligibility_status",
        F.when(
            F.col("within_study_scope") == 0,
            "outside_study_scope"
        ).when(
            F.col("residential_area") == 0,
            "no_positive_population"
        ).when(
            F.col("sufficient_license_records") == 0,
            "insufficient_license_records"
        ).otherwise(
            "eligible"
        )
    )

    print("\nAnalytical eligibility results:")

    df.groupBy(
        "eligibility_status"
    ).count().orderBy(
        F.col("count").desc()
    ).show(truncate=False)

    eligible = df.filter(
        F.col("ranking_eligible") == 1
    )

    print(f"Total geographic areas: {df.count()}")
    print(f"Ranking-eligible areas: {eligible.count()}")

    print("\nMissing income among eligible areas:")

    print(
        eligible.filter(
            F.col("median_household_income").isNull()
        ).count()
    )

    print("\nAvailability gaps among eligible areas:")

    eligible.agg(
        F.sum(
            "veterinary_availability_gap"
        ).alias("veterinary"),

        F.sum(
            "pet_store_availability_gap"
        ).alias("pet_stores"),

        F.sum(
            "grooming_availability_gap"
        ).alias("grooming"),

        F.sum(
            "total_pet_service_availability_gap"
        ).alias("all_services")
    ).show()

    return df

def save_analytical_dataset(df):
    """Save our integrated service metrics for further analysis."""

    print("\nSaving analytical dataset...")

    FINAL_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    output_path = FINAL_DIR / "nyc_service_metrics"

    df.write.mode(
        "overwrite"
    ).parquet(
        output_path.resolve().as_uri()
    )

    print(f"Saved dataset to: {output_path}")

    print("\nExporting service metrics CSV...")

    csv_path = FINAL_DIR / "nyc_service_metrics_csv"

    # Our final ZIP-level dataset is small enough
    # to export as a single CSV for Tableau.
    df.coalesce(1).write.mode(
        "overwrite"
    ).option(
        "header", True
    ).csv(
        csv_path.resolve().as_uri()
    )

    print(f"Saved CSV to: {csv_path}")

    print("\nAnalytical dataset export complete!")

def main():

    spark = create_spark_session()

    try:

        integrated = load_final_dataset(
            spark, "nyc_zip_integrated"
        )

        services = load_final_dataset(
            spark, "osm_services_assigned"
        )

        proximity = load_final_dataset(
            spark, "service_proximity"
        )

        dog_runs = load_final_dataset(
            spark, "dog_runs_assigned"
        )

        # Replace the reported-ZIP facility counts with counts
        # that include dog runs recovered by location.
        integrated = update_dog_facility_counts(
            integrated, dog_runs
        )

        service_counts = aggregate_pet_services(
            spark, services
        )

        joined = join_service_datasets(
            integrated,
            service_counts,
            proximity
        )

        analytical = calculate_service_metrics(joined)

        analytical = define_analytical_eligibility(
            analytical
        )

        analytical.cache()

        validate_service_metrics(
            analytical,
            expected_count=integrated.count()
        )

        investigate_geographic_scope(analytical)

        analytical.printSchema()

        save_analytical_dataset(analytical)

        analytical.unpersist()

        print("\nService metrics pipeline complete!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()