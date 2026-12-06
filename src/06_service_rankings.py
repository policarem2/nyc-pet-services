from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ingest_profile import create_spark_session


FINAL_DIR = Path("data/final")

SERVICE_TYPES = [
    "veterinary",
    "pet_store",
    "grooming"
]


def load_analytical_dataset(spark):
    """Load our integrated service metrics dataset."""

    path = FINAL_DIR / "nyc_service_metrics"

    if not path.exists():
        raise FileNotFoundError(
            f"Dataset not found: {path}"
        )

    df = spark.read.parquet(
        path.resolve().as_uri()
    )

    print(f"\nTotal records: {df.count():,}")
    print(f"Total columns: {len(df.columns)}")

    return df


def prepare_ranking_dataset(df):
    """Keep areas that meet our eligibility criteria."""

    eligible = df.filter(
        F.col("ranking_eligible") == 1
    )

    print(
        f"\nRanking-eligible areas: "
        f"{eligible.count():,}"
    )

    # Make sure the fields used in our rankings
    # contain valid values.
    required_columns = [
        "active_license_records",
        "veterinary_per_1000_licenses",
        "pet_store_per_1000_licenses",
        "grooming_per_1000_licenses",
        "nearest_veterinary_km",
        "nearest_pet_store_km",
        "nearest_grooming_km"
    ]

    for column in required_columns:

        missing = eligible.filter(
            F.col(column).isNull()
        ).count()

        if missing > 0:
            raise ValueError(
                f"{column} contains "
                f"{missing} missing values."
            )

    if eligible.count() < 2:
        raise ValueError(
            "Not enough areas to calculate rankings."
        )

    print("Ranking dataset validation passed.")

    return eligible


def calculate_demand_percentile(df):
    """Measure relative licensing demand."""

    # Higher licensing counts should receive
    # higher demand percentile scores.
    demand_window = Window.orderBy(
        F.col("active_license_records").asc()
    )

    return df.withColumn(
        "demand_percentile",
        F.percent_rank().over(demand_window)
    )


def calculate_service_rankings(df, service_type):
    """Calculate opportunity scores for one service type."""

    print(
        f"\nCalculating {service_type} rankings..."
    )

    availability_column = (
        f"{service_type}_per_1000_licenses"
    )

    distance_column = (
        f"nearest_{service_type}_km"
    )

    # Lower service availability should receive
    # a higher scarcity percentile. Many areas have no
    # services and tie, and percent_rank() gives ties the
    # lowest position. Ranking ascending and subtracting
    # from 1 gives tied zero-service areas the top value.
    scarcity_window = Window.orderBy(
        F.col(availability_column).asc()
    )

    # Greater distances should receive
    # a higher proximity disadvantage percentile.
    proximity_window = Window.orderBy(
        F.col(distance_column).asc()
    )

    scarcity_column = (
        f"{service_type}_scarcity_percentile"
    )

    proximity_column = (
        f"{service_type}_proximity_percentile"
    )

    score_column = (
        f"{service_type}_opportunity_score"
    )

    rank_column = f"{service_type}_rank"

    df = df.withColumn(
        scarcity_column,
        1 - F.percent_rank().over(scarcity_window)
    )

    df = df.withColumn(
        proximity_column,
        F.percent_rank().over(proximity_window)
    )

    # Give demand, scarcity and proximity equal
    # weight in our initial opportunity score.
    df = df.withColumn(
        score_column,
        (
            F.col("demand_percentile")
            + F.col(scarcity_column)
            + F.col(proximity_column)
        ) / 3 * 100
    )

    # Rank the highest opportunity scores first.
    # Keep tied scores at the same rank.
    ranking_window = Window.orderBy(
        F.col(score_column).desc()
    )

    df = df.withColumn(
        rank_column,
        F.rank().over(ranking_window)
    )

    # Round only after calculating the ranks.
    df = df.withColumn(
        score_column,
        F.round(F.col(score_column), 2)
    )

    return df


def display_rankings(df, service_type):
    """Display the highest-ranked geographic areas."""

    print(
        f"\nTop 15 areas for {service_type}:"
    )

    df.select(
        "zipcode",
        f"{service_type}_rank",
        "active_license_records",
        f"{service_type}_count",
        f"{service_type}_per_1000_licenses",
        f"nearest_{service_type}_km",
        f"{service_type}_opportunity_score"
    ).orderBy(
        f"{service_type}_rank",
        "zipcode"
    ).show(15, truncate=False)

def save_rankings(analytical, ranked):
    """Save our ranking results for clustering and Tableau."""

    FINAL_DIR.mkdir(parents=True, exist_ok=True)

    # Save our eligible areas for further Spark analysis.
    ranked_path = FINAL_DIR / "nyc_service_rankings"

    ranked.coalesce(1).write.mode("overwrite").parquet(
        ranked_path.resolve().as_uri()
    )

    print(f"\nSaved rankings to: {ranked_path}")

    # Identify the new columns created during ranking.
    ranking_columns = [
        column for column in ranked.columns
        if column not in analytical.columns
    ]

    ranking_features = ranked.select(
        "zipcode",
        *ranking_columns
    )

    # Keep all 221 areas available for Tableau,
    # including those excluded from our rankings.
    comprehensive = analytical.join(
        ranking_features,
        on="zipcode",
        how="left"
    )

    # Make sure the join didn't add or remove records.
    if comprehensive.count() != analytical.count():
        raise ValueError("Unexpected row count after ranking join.")

    csv_path = FINAL_DIR / "nyc_service_rankings_csv"

    comprehensive.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(
        csv_path.resolve().as_uri()
    )

    print(f"Ranked records: {ranked.count()}")
    print(f"Comprehensive records: {comprehensive.count()}")
    print(f"Comprehensive columns: {len(comprehensive.columns)}")

    print(f"Saved Tableau CSV to: {csv_path}")
    print("\nRanking exports complete!")

def main():

    spark = create_spark_session()

    try:

        analytical = load_analytical_dataset(spark)

        ranked = prepare_ranking_dataset(analytical)

        ranked = calculate_demand_percentile(ranked)

        for service_type in SERVICE_TYPES:

            ranked = calculate_service_rankings(
                ranked,
                service_type
            )

        ranked.cache()

        print(f"\nRanked records: {ranked.count():,}")
        print(f"Ranked columns: {len(ranked.columns)}")

        for service_type in SERVICE_TYPES:

            display_rankings(
                ranked,
                service_type
            )

        ranked.printSchema()

        save_rankings(analytical, ranked)

        ranked.unpersist()

        print("\nInitial rankings complete!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()