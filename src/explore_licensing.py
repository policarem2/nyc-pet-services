
"""
NYC Pet Services Demand Analysis
Exploring our cleaned licensing data before aggregation.
"""

from pyspark.sql import functions as F
from ingest_profile import create_spark_session


def main():
    spark = create_spark_session()

    try:
        # Load our cleaned licensing data.
        df = spark.read.parquet(
            "data/processed/dog_licensing"
        )

        # Check the time period covered by our records.
        print("\nLicensing date ranges:")

        df.agg(
            F.min("license_issued").alias("earliest_issue"),
            F.max("license_issued").alias("latest_issue"),
            F.min("license_expired").alias("earliest_expiration"),
            F.max("license_expired").alias("latest_expiration")
        ).show(truncate=False)

        # See how licensing records are distributed by year.
        print("\nRecords by issue year:")

        (
            df
            .groupBy(F.year("license_issued").alias("year"))
            .count()
            .orderBy("year")
            .show(100)
        )

        # Check which years the data was extracted.
        print("\nRecords by extract year:")

        (
            df
            .groupBy("extract_year")
            .count()
            .orderBy("extract_year")
            .show(100)
        )

        # Check how many different ZIP codes we have.
        print("\nDistinct ZIP codes:")

        print(df.select("zipcode").distinct().count())

        # Look at the ZIP codes with the most licensing records.
        print("\nTop 20 ZIP codes by licensing records:")

        (
            df
            .groupBy("zipcode")
            .count()
            .orderBy(F.desc("count"))
            .show(20)
        )

        # Check for missing dates after cleaning.
        print("\nMissing licensing dates:")

        df.agg(
            F.count(
                F.when(F.col("license_issued").isNull(), 1)
            ).alias("missing_issue_dates"),
            F.count(
                F.when(F.col("license_expired").isNull(), 1)
            ).alias("missing_expiration_dates")
        ).show()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
