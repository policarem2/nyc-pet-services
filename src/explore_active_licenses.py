
"""
NYC Pet Services Demand Analysis
Exploring active licensing records for our analysis period.
"""

from pyspark.sql import functions as F
from ingest_profile import create_spark_session

REFERENCE_DATE = "2024-12-31"


def main():
    spark = create_spark_session()

    try:
        df = spark.read.parquet(
            "data/processed/dog_licensing"
        )

        reference_date = F.to_date(F.lit(REFERENCE_DATE))

        # Find records with licenses valid on our reference date.
        active = df.filter(
            (F.col("license_issued") <= reference_date)
            & (F.col("license_expired") >= reference_date)
        )

        active_count = active.count()

        print(f"\nReference date: {REFERENCE_DATE}")
        print(f"Active licensing records: {active_count:,}")

        # Check for repeated records across different extracts.
        comparison_columns = [
            column for column in active.columns
            if column != "extract_year"
        ]

        distinct_records = active.dropDuplicates(
            comparison_columns
        )

        distinct_count = distinct_records.count()

        print(f"Distinct licensing records: {distinct_count:,}")
        print(
            f"Additional repeated records: "
            f"{active_count - distinct_count:,}"
        )

        # Check the geographic coverage of our filtered data.
        print("\nDistinct ZIP codes:")

        print(
            distinct_records
            .select("zipcode")
            .distinct()
            .count()
        )

        print("\nTop 20 ZIP codes:")

        (
            distinct_records
            .groupBy("zipcode")
            .count()
            .orderBy(F.desc("count"))
            .show(20)
        )

        # Check for unusual licensing validity periods.
        print("\nRecords with expiration before issue:")

        print(
            df.filter(
                F.col("license_expired") < F.col("license_issued")
            ).count()
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
