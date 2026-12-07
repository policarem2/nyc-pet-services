
"""
NYC Pet Services Demand Analysis

Explore Overture Maps Places as a supplementary
source for commercial pet service locations.
"""

from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


OVERTURE_FILE = Path(
    "data/raw/overture/nyc_places.parquet"
)


def explore_overture():

    spark = (
        SparkSession.builder
        .appName("Explore Overture Places")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        places = spark.read.parquet(
            OVERTURE_FILE.resolve().as_uri()
        )

        print(f"\nTotal records: {places.count():,}")

        # Search for potentially relevant category labels.
        pattern = r"pet|vet|animal|groom|dog|cat"

        print("\nRelevant basic categories:")

        (
            places
            .groupBy("basic_category")
            .count()
            .filter(
                F.lower("basic_category").rlike(pattern)
            )
            .orderBy(F.desc("count"))
            .show(100, truncate=False)
        )

        # Primary taxonomy gives us more specific
        # classifications than the basic category.
        print("\nRelevant primary taxonomy categories:")

        (
            places
            .select(
                F.col("taxonomy.primary").alias("category")
            )
            .groupBy("category")
            .count()
            .filter(
                F.lower("category").rlike(pattern)
            )
            .orderBy(F.desc("count"))
            .show(100, truncate=False)
        )

        # Some businesses may provide additional services
        # beyond their primary classification.
        print("\nRelevant alternate taxonomy categories:")

        (
            places
            .select(
                F.explode("taxonomy.alternates").alias(
                    "category"
                )
            )
            .groupBy("category")
            .count()
            .filter(
                F.lower("category").rlike(pattern)
            )
            .orderBy(F.desc("count"))
            .show(100, truncate=False)
        )

        print("\nOperating status distribution:")

        (
            places
            .groupBy("operating_status")
            .count()
            .orderBy(F.desc("count"))
            .show(truncate=False)
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    explore_overture()
