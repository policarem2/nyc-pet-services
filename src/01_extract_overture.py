
"""
NYC Pet Services Demand Analysis

Extract relevant pet service locations from
Overture Maps to supplement our OSM dataset.
"""

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from shapely import from_wkb


OVERTURE_FILE = Path(
    "data/raw/overture/nyc_places.parquet"
)

OUTPUT_FILE = Path(
    "data/raw/overture/pet_services.json"
)


# Map Overture categories to our existing service types.
SERVICE_CATEGORIES = {
    "veterinarian": "veterinary",
    "animal_hospital": "veterinary",
    "emergency_pet_hospital": "veterinary",
    "veterinary_care": "veterinary",
    "pet_store": "pet_store",
    "aquatic_pet_store": "pet_store",
    "pet_groomer": "grooming"
}


def extract_pet_services():

    spark = (
        SparkSession.builder
        .appName("Extract Overture Pet Services")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        places = spark.read.parquet(
            OVERTURE_FILE.resolve().as_uri()
        )

        # Combine primary and alternate classifications.
        places = places.withColumn(
            "categories",
            F.array_distinct(
                F.concat(
                    F.array(F.col("taxonomy.primary")),
                    F.coalesce(
                        F.col("taxonomy.alternates"),
                        F.array().cast("array<string>")
                    )
                )
            )
        )

        # Expand categories so a business can offer
        # more than one type of pet service.
        services = places.withColumn(
            "category",
            F.explode("categories")
        )

        services = services.filter(
            F.col("category").isin(
                list(SERVICE_CATEGORIES.keys())
            )
        )

        print("\nMatching category distribution:")

        (
            services
            .groupBy("category")
            .count()
            .orderBy(F.desc("count"))
            .show(truncate=False)
        )

        print("\nMatching operating status distribution:")

        (
            services
            .groupBy("operating_status")
            .count()
            .show(truncate=False)
        )

        # Keep open businesses and those whose
        # operating status is unknown.
        services = services.filter(
            F.col("operating_status").isNull()
            | (F.col("operating_status") == "open")
        )

        # Convert Overture categories to the service
        # names already used throughout our pipeline.
        mapping = F.create_map(
            *[
                F.lit(value)
                for pair in SERVICE_CATEGORIES.items()
                for value in pair
            ]
        )

        services = services.withColumn(
            "service_type",
            mapping[F.col("category")]
        )

        # Prevent overlapping categories from counting
        # the same location twice for one service type.
        services = services.dropDuplicates(
            ["id", "service_type"]
        )

        services = services.select(
            "id",
            "service_type",
            F.col("names.primary").alias("name"),
            "geometry",
            "addresses",
            "confidence",
            "operating_status",
            "sources"
        )

        print("\nFiltered service distribution:")

        (
            services
            .groupBy("service_type")
            .count()
            .orderBy("service_type")
            .show(truncate=False)
        )

        print("\nConfidence summary:")

        (
            services
            .groupBy("service_type")
            .agg(
                F.min("confidence").alias("minimum"),
                F.avg("confidence").alias("average"),
                F.max("confidence").alias("maximum")
            )
            .show(truncate=False)
        )

        records = []
        invalid_geometry = 0

        # Collect only the filtered subset, not the
        # entire 703,000-record dataset.
        for row in services.collect():

            if row.geometry is None:
                invalid_geometry += 1
                continue

            try:
                point = from_wkb(bytes(row.geometry))

                if (
                    point.geom_type != "Point"
                    or point.is_empty
                ):
                    invalid_geometry += 1
                    continue

                latitude = point.y
                longitude = point.x

                if not (
                    -90 <= latitude <= 90
                    and -180 <= longitude <= 180
                ):
                    invalid_geometry += 1
                    continue

            except Exception:
                invalid_geometry += 1
                continue

            address = (
                row.addresses[0]
                if row.addresses
                else None
            )

            record = {
                "overture_id": row.id,
                "service_type": row.service_type,
                "name": row.name,
                "latitude": latitude,
                "longitude": longitude,
                "zipcode": (
                    address.postcode if address else None
                ),
                "address": (
                    address.freeform if address else None
                ),
                "city": (
                    address.locality if address else None
                ),
                "confidence": row.confidence,
                "operating_status": row.operating_status,
                "source": "overture",
                "sources": [
                    source.asDict(recursive=True)
                    for source in (row.sources or [])
                    if source is not None
                ]
            }

            records.append(record)

        if not records:
            raise RuntimeError(
                "No Overture pet services were extracted."
            )

        # Write to a temporary file before replacing
        # the final output.
        temporary_path = OUTPUT_FILE.with_suffix(".tmp")

        with temporary_path.open(
            "w", encoding="utf-8"
        ) as file:
            json.dump(
                records,
                file,
                indent=2,
                ensure_ascii=False
            )

        temporary_path.replace(OUTPUT_FILE)

        print("\nOverture extraction complete!")
        print(f"Extracted records: {len(records):,}")
        print(f"Invalid geometry: {invalid_geometry:,}")
        print(f"Saved dataset to: {OUTPUT_FILE}")

    finally:
        spark.stop()


if __name__ == "__main__":
    extract_pet_services()
