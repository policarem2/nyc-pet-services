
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

# 311 complaint years acquired by 00_download_external.py.
COMPLAINT_START_YEAR = 2021
COMPLAINT_END_YEAR = 2025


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


def clean_311_complaints(df):
    """Clean and categorize animal-related 311 complaints."""

    print("\nCleaning 311 complaints...")

    original_count = df.count()

    # Remove exact duplicate records.
    df = df.dropDuplicates()

    distinct_count = df.count()

    # Keep the columns that are useful for our analysis.
    df = df.select(
        "unique_key",
        "incident_zip",
        "complaint_type",
        "descriptor",
        "created_date",
        "closed_date",
        "borough",
        "latitude",
        "longitude",
        "status",
        "agency"
    )

    df = (
        df
        .withColumnRenamed("unique_key", "complaint_id")
        .withColumnRenamed("incident_zip", "zipcode")
    )

    # Reuse the ZIP cleaning function from our other datasets.
    df = standardize_zipcode(df)

    # Convert dates and geographic coordinates to useful data types.
    df = (
        df
        .withColumn(
            "created_date",
            F.expr("try_cast(created_date AS DATE)")
        )
        .withColumn(
            "closed_date",
            F.expr("try_cast(closed_date AS DATE)")
        )
        .withColumn(
            "latitude",
            F.expr("try_cast(latitude AS DOUBLE)")
        )
        .withColumn(
            "longitude",
            F.expr("try_cast(longitude AS DOUBLE)")
        )
        .withColumn(
            "borough",
            F.upper(F.trim(F.col("borough")))
        )
    )

    # Check complaint IDs before counting individual service requests.
    missing_ids = df.filter(
        F.col("complaint_id").isNull() |
        (F.trim(F.col("complaint_id")) == "")
    ).count()

    duplicate_ids = (
        df.groupBy("complaint_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"Missing complaint IDs: {missing_ids:,}")
    print(f"Repeated complaint IDs: {duplicate_ids:,}")

    if missing_ids > 0 or duplicate_ids > 0:
        raise ValueError("Complaint IDs need further inspection.")

    # Make sure all complaints belong to our intended analysis years.
    invalid_dates = df.filter(
        F.col("created_date").isNull() |
        ~F.year("created_date").between(
            COMPLAINT_START_YEAR, COMPLAINT_END_YEAR
        )
    ).count()

    if invalid_dates > 0:
        raise ValueError("Unexpected complaint creation dates.")

    # Group related complaints so we can analyze them separately.
    complaint_type = F.col("complaint_type")
    descriptor = F.col("descriptor")

    welfare = complaint_type.isin(
        "Animal-Abuse",
        "Illegal Animal Kept as Pet",
        "Illegal Animal Sold"
    )

    dog_community = (
        (complaint_type == "Unleashed Dog") |
        (
            (complaint_type == "Noise") &
            descriptor.isin("Noise, Barking Dog (NR5)", "Dog")
        ) |
        (
            (complaint_type == "Dirty Condition") &
            (descriptor == "Dog Waste")
        ) |
        # Off-leash dogs are reported under more than one
        # complaint type, such as "Animal in a Park".
        (descriptor == "Dog Off Leash")
    )

    facility = (
        complaint_type.isin(
            "Pet Shop",
            "Animal Facility - No Permit",
            "Unsanitary Animal Facility"
        ) |
        (
            (complaint_type == "Consumer Complaint") &
            (descriptor == "Pet Store")
        )
    )

    sanitation = (
        (complaint_type == "Unsanitary Animal Pvt Property") |
        (
            (complaint_type == "Food Establishment") &
            (descriptor == "Pet/Animal")
        )
    )

    df = df.withColumn(
        "complaint_category",
        F.when(welfare, "animal_welfare")
        .when(dog_community, "dog_community")
        .when(facility, "facility_commercial")
        .when(sanitation, "animal_sanitation")
        .otherwise("general_animal")
    )

    # Keep complaints with missing ZIPs for possible geographic
    # recovery later instead of immediately throwing them away.
    missing_zipcodes = df.filter(
        F.col("zipcode").isNull()
    ).count()

    missing_coordinates = df.filter(
        F.col("latitude").isNull() |
        F.col("longitude").isNull()
    ).count()

    print(f"Original records: {original_count:,}")
    print(
        f"Exact duplicates removed: "
        f"{original_count - distinct_count:,}"
    )
    print(f"Missing or invalid ZIP codes: {missing_zipcodes:,}")
    print(f"Missing coordinates: {missing_coordinates:,}")
    print(f"Cleaned records: {df.count():,}")

    print("\nComplaint category distribution:")

    (
        df.groupBy("complaint_category")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )

    return df


def clean_osm_pet_services(df):
    """Clean our extracted OpenStreetMap pet service records."""

    print("\nCleaning OpenStreetMap pet services...")

    original_count = df.count()

    # Keep the fields we need for geographic analysis.
    # Additional OSM tags are preserved in the raw JSON.
    df = df.select(
        "osm_id",
        "osm_type",
        "service_type",
        "name",
        "latitude",
        "longitude",
        "zipcode",
        "street",
        "house_number",
        "city"
    )

    df = df.dropDuplicates()

    distinct_count = df.count()

    # Standardize text fields and replace empty strings
    # with null values.
    text_columns = [
        "name",
        "street",
        "house_number",
        "city"
    ]

    for column in text_columns:

        df = df.withColumn(
            column,
            F.when(
                F.length(F.trim(F.col(column))) > 0,
                F.trim(F.col(column))
            )
        )

    df = df.withColumn(
        "service_type",
        F.lower(F.trim(F.col("service_type")))
    )

    df = df.withColumn(
        "osm_type",
        F.lower(F.trim(F.col("osm_type")))
    )

    df = standardize_zipcode(df)

    # Keep records with valid coordinates.
    df = df.filter(
        F.col("latitude").between(-90, 90) &
        F.col("longitude").between(-180, 180)
    )

    # Validate our three service categories.
    invalid_services = df.filter(
        F.col("service_type").isNull() |
        ~F.col("service_type").isin(
            "veterinary",
            "pet_store",
            "grooming"
        )
    ).count()

    if invalid_services > 0:
        raise ValueError("Unexpected OSM service categories.")

    # Validate the identifiers used to distinguish OSM elements.
    invalid_identifiers = df.filter(
        F.col("osm_id").isNull() |
        F.col("osm_type").isNull() |
        ~F.col("osm_type").isin("n", "w")
    ).count()

    if invalid_identifiers > 0:
        raise ValueError("Invalid OSM identifiers.")

    # An OSM ID is only unique within its element type.
    # Include service type since a location can offer
    # more than one service.
    repeated_identifiers = (
        df.groupBy(
            "osm_type",
            "osm_id",
            "service_type"
        )
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if repeated_identifiers > 0:
        raise ValueError("Repeated OSM service identifiers.")

    cleaned_count = df.count()

    missing_zipcodes = df.filter(
        F.col("zipcode").isNull()
    ).count()

    missing_names = df.filter(
        F.col("name").isNull()
    ).count()

    print(f"Original records: {original_count:,}")

    print(
        f"Exact duplicates removed: "
        f"{original_count - distinct_count:,}"
    )

    print(
        f"Invalid coordinates removed: "
        f"{distinct_count - cleaned_count:,}"
    )

    print(f"Cleaned records: {cleaned_count:,}")
    print(f"Missing ZIP codes: {missing_zipcodes:,}")
    print(f"Missing business names: {missing_names:,}")
    print(f"Repeated identifiers: {repeated_identifiers:,}")

    print("\nService distribution:")

    (
        df.groupBy("service_type")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )

    print("\nOSM element distribution:")

    (
        df.groupBy("osm_type")
        .count()
        .show(truncate=False)
    )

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
        # Load our raw datasets.
        dog_licensing = load_json_dataset(
            spark, "dog_licensing"
        )

        dog_runs = load_json_dataset(
            spark, "dog_runs"
        )

        census = load_csv_dataset(
            spark, RAW_DIR / "census" / "acs_2024.csv"
        )

        complaints = load_json_dataset(
            spark, "311"
        )

        osm_services = load_json_dataset(
            spark, "osm_pet_services"
        )

        # Clean each dataset using its own cleaning function.
        cleaned_licensing = clean_dog_licensing(dog_licensing)
        cleaned_runs = clean_dog_runs(dog_runs)
        cleaned_census = clean_census(census)
        cleaned_complaints = clean_311_complaints(complaints)
        cleaned_osm = clean_osm_pet_services(osm_services)

        # Store our cleaned DataFrames together so we can
        # inspect and save them using the same loop.
        datasets = {
            "dog_licensing": cleaned_licensing,
            "dog_runs": cleaned_runs,
            "census": cleaned_census,
            "311_complaints": cleaned_complaints,
            "osm_pet_services": cleaned_osm
        }

        for dataset_name, df in datasets.items():

            print(f"\nCleaned dataset: {dataset_name}")

            df.printSchema()
            df.show(5, truncate=30)

            save_cleaned_dataset(df, dataset_name)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
