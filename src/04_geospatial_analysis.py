
"""
NYC Pet Services Demand Analysis

Use MongoDB's geospatial capabilities to assign pet
services to ZCTAs and calculate service accessibility.
"""

from pathlib import Path

from pymongo import MongoClient, GEOSPHERE, ReplaceOne, UpdateOne
from pyspark.sql import functions as F

import json
import re

from ingest_profile import (
    create_spark_session,
    load_json_dataset
)


PROCESSED_DIR = Path("data/processed")
FINAL_DIR = Path("data/final")

MONGO_URI = "mongodb://localhost:27017/"
DATABASE_NAME = "nyc_pet_services"

OVERTURE_FILE = Path("data/raw/overture/pet_services.json")
MIN_OVERTURE_CONFIDENCE = 0.50


def connect_to_mongodb():
    """Connect to our local MongoDB database."""

    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )

    # Make sure the server is actually responding.
    client.admin.command("ping")

    database = client[DATABASE_NAME]

    print("\nConnected to MongoDB!")
    print(f"Database: {DATABASE_NAME}")

    return client, database


def initialize_collections(database):
    """Prepare collections for our geographic datasets."""

    zctas = database["zcta_boundaries"]
    services = database["combined_pet_services"]

    # Create geospatial indexes so MongoDB can efficiently
    # search geographic points and polygon boundaries.
    zctas.create_index([
        ("geometry", GEOSPHERE)
    ])

    services.create_index([
        ("location", GEOSPHERE)
    ])

    print("\nMongoDB collections initialized.")

    print("\nZCTA indexes:")
    print(zctas.index_information())

    print("\nPet service indexes:")
    print(services.index_information())

    return zctas, services


def import_zcta_boundaries(spark, collection):
    """Import NYC ZCTA boundaries into MongoDB."""

    print("\nImporting NYC ZCTA boundaries...")

    df = load_json_dataset(spark, "nyc_zctas")

    df = df.select(
        "zcta5",
        "centlat",
        "centlon",
        "intptlat",
        "intptlon",
        "the_geom"
    )

    operations = []

    # Our boundary dataset is small enough to bring
    # into Python for insertion into MongoDB.
    for row in df.collect():

        record = row.asDict(recursive=True)

        zipcode = record["zcta5"].strip()
        geometry = record["the_geom"]

        if not geometry:
            raise ValueError(
                f"Missing geometry for ZCTA {zipcode}"
            )

        if geometry["type"] not in (
            "Polygon", "MultiPolygon"
        ):
            raise ValueError(
                f"Unexpected geometry for ZCTA {zipcode}"
            )

        document = {
            "_id": zipcode,
            "zipcode": zipcode,
            "geometry": geometry,
            "centroid": {
                "type": "Point",
                "coordinates": [
                    float(record["centlon"]),
                    float(record["centlat"])
                ]
            },
            "internal_point": {
                "type": "Point",
                "coordinates": [
                    float(record["intptlon"]),
                    float(record["intptlat"])
                ]
            }
        }

        # Replace an existing document or insert it
        # if this ZIP code isn't in MongoDB yet.
        operations.append(
            ReplaceOne(
                {"_id": zipcode},
                document,
                upsert=True
            )
        )

    if not operations:
        raise ValueError("No ZCTA boundaries to import.")

    result = collection.bulk_write(operations)

    print(f"Input boundaries: {len(operations):,}")
    print(f"New documents: {result.upserted_count:,}")
    print(f"Existing documents: {result.matched_count:,}")

    print(
        f"Total ZCTA documents: "
        f"{collection.count_documents({}):,}"
    )


def import_pet_services(spark, collection):
    """Import our cleaned OSM service locations."""

    print("\nImporting OpenStreetMap pet services...")

    input_path = PROCESSED_DIR / "osm_pet_services"

    df = spark.read.parquet(
        input_path.resolve().as_uri()
    )

    operations = []

    for row in df.collect():

        record = row.asDict()

        # Combine the element type, ID and service type
        # to create a unique identifier for each record.
        document_id = (
            f"{record['osm_type']}_"
            f"{record['osm_id']}_"
            f"{record['service_type']}"
        )

        document = {
            "_id": document_id,
            "source": "osm",
            "osm_id": record["osm_id"],
            "osm_type": record["osm_type"],
            "service_type": record["service_type"],
            "name": record["name"],
            "reported_zipcode": record["zipcode"],
            "street": record["street"],
            "house_number": record["house_number"],
            "city": record["city"],
            "location": {
                "type": "Point",
                "coordinates": [
                    record["longitude"],
                    record["latitude"]
                ]
            }
        }

        operations.append(
            ReplaceOne(
                {"_id": document_id},
                document,
                upsert=True
            )
        )

    if not operations:
        raise ValueError("No pet services to import.")

    result = collection.bulk_write(operations)

    print(f"Input service records: {len(operations):,}")
    print(f"New documents: {result.upserted_count:,}")
    print(f"Existing documents: {result.matched_count:,}")

    print(
        f"Total service documents: "
        f"{collection.count_documents({}):,}"
    )

    print("\nService distribution:")

    pipeline = [
        {
            "$group": {
                "_id": "$service_type",
                "count": {"$sum": 1}
            }
        },
        {
            "$sort": {"count": -1}
        }
    ]

    for result in collection.aggregate(pipeline):
        print(f"  {result['_id']}: {result['count']:,}")


def import_overture_services(collection):
    """Import supplementary pet services from Overture."""

    print("\nImporting Overture pet services...")

    with OVERTURE_FILE.open("r", encoding="utf-8") as file:
        records = json.load(file)

    operations = []
    excluded = 0

    for record in records:
        confidence = record.get("confidence")

        # Exclude records with low or missing confidence.
        if confidence is None or confidence < MIN_OVERTURE_CONFIDENCE:
            excluded += 1
            continue

        document_id = (
            f"overture_{record['overture_id']}_"
            f"{record['service_type']}"
        )

        zipcode = record.get("zipcode")
        if zipcode:
            zipcode = zipcode.strip()
            if not re.fullmatch(r"[0-9]{5}", zipcode):
                zipcode = None
        else:
            zipcode = None

        document = {
            "_id": document_id,
            "source": "overture",
            "overture_id": record["overture_id"],
            "osm_id": None,
            "osm_type": None,
            "service_type": record["service_type"],
            "name": record["name"],
            "reported_zipcode": zipcode,
            "street": None,
            "house_number": None,
            "address": record.get("address"),
            "city": record.get("city"),
            "confidence": confidence,
            "operating_status": record.get("operating_status"),
            "sources": record.get("sources", []),
            "location": {
                "type": "Point",
                "coordinates": [
                    record["longitude"],
                    record["latitude"]
                ]
            }
        }

        operations.append(
            ReplaceOne({"_id": document_id}, document, upsert=True)
        )

    if not operations:
        raise ValueError("No Overture records available for import.")

    collection.bulk_write(operations)

    print(f"Input records: {len(records):,}")
    print(f"Excluded by confidence: {excluded:,}")
    print(f"Imported records: {len(operations):,}")
    print(f"Combined service records: {collection.count_documents({}):,}")


def assign_services_to_zctas(zctas, services):
    """Assign pet services to ZCTAs using their coordinates."""

    print("\nAssigning pet services to NYC ZCTAs...")

    operations = []

    # Track the different outcomes so we can see how
    # much geographic information we're recovering.
    assignment_counts = {
        "confirmed": 0,
        "recovered": 0,
        "corrected": 0,
        "outside_study_area": 0,
        "boundary_resolved": 0,
        "ambiguous": 0
    }

    for service in services.find():

        reported_zipcode = service.get("reported_zipcode")
        assigned_zipcode = None

        # Find the ZCTA polygons that intersect
        # this service's geographic location.
        matches = list(
            zctas.find(
                {
                    "geometry": {
                        "$geoIntersects": {
                            "$geometry": service["location"]
                        }
                    }
                },
                {
                    "_id": 0,
                    "zipcode": 1
                }
            )
        )

        matching_zipcodes = [
            match["zipcode"]
            for match in matches
        ]

        if len(matching_zipcodes) == 0:

            status = "outside_study_area"

        elif len(matching_zipcodes) == 1:

            assigned_zipcode = matching_zipcodes[0]

            if reported_zipcode is None:
                status = "recovered"

            elif reported_zipcode == assigned_zipcode:
                status = "confirmed"

            else:
                status = "corrected"

        else:

            # If a point intersects multiple boundaries,
            # use its reported ZIP only if it is a match.
            if reported_zipcode in matching_zipcodes:

                assigned_zipcode = reported_zipcode
                status = "boundary_resolved"

            else:

                status = "ambiguous"

        assignment_counts[status] += 1

        # Preserve the original reported ZIP so we can
        # compare it with our geographic assignment.
        operations.append(
            UpdateOne(
                {"_id": service["_id"]},
                {
                    "$set": {
                        "assigned_zipcode": assigned_zipcode,
                        "assignment_status": status,
                        "matching_zctas": matching_zipcodes
                    }
                }
            )
        )

    if not operations:
        raise ValueError("No services available for assignment.")

    result = services.bulk_write(operations)

    print("\nGeographic assignment results:")

    for status, count in assignment_counts.items():
        print(f"  {status}: {count:,}")

    assigned_count = services.count_documents(
        {"assigned_zipcode": {"$ne": None}}
    )

    total_count = services.count_documents({})

    print(f"\nTotal service records: {total_count:,}")
    print(f"Documents matched: {result.matched_count:,}")
    print(f"Successfully assigned: {assigned_count:,}")

    print(
        f"Assignment percentage: "
        f"{assigned_count / total_count * 100:.2f}%"
    )

    print("\nAssigned services by category:")

    pipeline = [
        {
            "$match": {
                "assigned_zipcode": {"$ne": None}
            }
        },
        {
            "$group": {
                "_id": "$service_type",
                "count": {"$sum": 1}
            }
        },
        {
            "$sort": {"count": -1}
        }
    ]

    for record in services.aggregate(pipeline):
        print(f"  {record['_id']}: {record['count']:,}")

    print("\nSample recovered ZIP codes:")

    recovered = services.find(
        {"assignment_status": "recovered"},
        {
            "_id": 0,
            "name": 1,
            "service_type": 1,
            "reported_zipcode": 1,
            "assigned_zipcode": 1
        }
    ).limit(10)

    for record in recovered:
        print(record)

    print("\nGeographic assignment complete!")


def investigate_duplicate_services(services):
    """Identify potentially duplicated physical businesses."""

    print("\nInvestigating potential duplicate businesses...")

    search_radius = 50
    candidates = []
    checked_pairs = set()

    for service in services.find():

        name = service.get("name")

        # Unnamed businesses cannot be compared reliably
        # using our name-based duplicate check.
        if not name:
            continue

        normalized_name = " ".join(
            name.lower().split()
        )

        # Find nearby services in the same category.
        # MongoDB returns distances in meters.
        pipeline = [
            {
                "$geoNear": {
                    "near": service["location"],
                    "distanceField": "distance_meters",
                    "maxDistance": search_radius,
                    "spherical": True,
                    "key": "location",
                    "query": {
                        "_id": {
                            "$ne": service["_id"]
                        },
                        "service_type": service["service_type"]
                    }
                }
            }
        ]

        for nearby in services.aggregate(pipeline):

            nearby_name = nearby.get("name")

            if not nearby_name:
                continue

            normalized_nearby_name = " ".join(
                nearby_name.lower().split()
            )

            if normalized_name != normalized_nearby_name:
                continue

            # Avoid reporting the same pair twice.
            pair = tuple(
                sorted([
                    service["_id"],
                    nearby["_id"]
                ])
            )

            if pair in checked_pairs:
                continue

            checked_pairs.add(pair)

            candidates.append({
                "name": name,
                "service_type": service["service_type"],
                "first_id": service["_id"],
                "second_id": nearby["_id"],
                "first_source": service.get("source"),
                "second_source": nearby.get("source"),
                "first_zipcode": service.get(
                    "assigned_zipcode"
                ),
                "second_zipcode": nearby.get(
                    "assigned_zipcode"
                ),
                "distance_meters": round(
                    nearby["distance_meters"], 2
                )
            })

    print(
        f"\nPotential duplicate pairs: "
        f"{len(candidates):,}"
    )

    for candidate in candidates:
        print(candidate)

    print("\nDuplicate investigation complete.")
    print("No records were removed.")

    return candidates


def remove_duplicate_services(services, candidates):
    """Keep OSM records for unambiguous cross-source matches."""

    if services.name != "combined_pet_services":
        raise RuntimeError("Unexpected service collection.")

    # Leave overlapping matches for review rather than guessing.
    pair_counts = {}
    for pair in candidates:
        for key in ("first_id", "second_id"):
            record_id = pair[key]
            pair_counts[record_id] = pair_counts.get(record_id, 0) + 1

    removed = 0
    for pair in candidates:
        if {pair["first_source"], pair["second_source"]} != {"osm", "overture"}:
            continue
        if pair["first_zipcode"] != pair["second_zipcode"]:
            continue
        if any(pair_counts[pair[key]] != 1 for key in ("first_id", "second_id")):
            continue

        osm_key = "first" if pair["first_source"] == "osm" else "second"
        other_key = "second" if osm_key == "first" else "first"
        osm_id = pair[f"{osm_key}_id"]
        overture_id = pair[f"{other_key}_id"]
        duplicate = services.find_one({"_id": overture_id, "source": "overture"})
        if duplicate is None:
            raise ValueError("Missing duplicate record.")

        # Preserve the matched source record for provenance.
        result = services.update_one(
            {"_id": osm_id, "source": "osm"},
            {"$set": {"matched_overture": duplicate}}
        )
        if result.matched_count != 1:
            raise ValueError("Missing OSM match.")
        removed += services.delete_one(
            {"_id": overture_id, "source": "overture"}
        ).deleted_count

    print(f"\nDuplicate records removed: {removed:,}")
    print(f"Candidate pairs retained for review: {len(candidates) - removed:,}")
    print(f"Final regional service records: {services.count_documents({}):,}")
    print(f"Assigned service records: {services.count_documents({'assigned_zipcode': {'$ne': None}}):,}")


def representative_point(geometry):
    """Approximate a dog run's location from its boundary."""

    # Dog runs are small, so the average of the first
    # polygon's outer ring gives a point inside the park.
    outer_ring = geometry["coordinates"][0][0]

    longitudes = [point[0] for point in outer_ring]
    latitudes = [point[1] for point in outer_ring]

    return {
        "type": "Point",
        "coordinates": [
            sum(longitudes) / len(longitudes),
            sum(latitudes) / len(latitudes)
        ]
    }


def assign_dog_runs_to_zctas(spark, zctas):
    """Recover ZIP codes for dog runs that are missing one."""

    input_path = PROCESSED_DIR / "dog_runs"

    df = spark.read.parquet(
        input_path.resolve().as_uri()
    )

    records = []

    assignment_counts = {
        "reported": 0,
        "recovered": 0,
        "outside_study_area": 0,
        "ambiguous": 0
    }

    for row in df.collect():
        record = row.asDict(recursive=True)

        zipcode = record["zipcode"]
        status = "reported"

        # Keep valid reported ZIPs and only use the
        # location to fill in missing ones.
        if zipcode is None:
            point = representative_point(record["geometry"])

            matches = [
                match["zipcode"]
                for match in zctas.find(
                    {
                        "geometry": {
                            "$geoIntersects": {
                                "$geometry": point
                            }
                        }
                    },
                    {"_id": 0, "zipcode": 1}
                )
            ]

            if len(matches) == 1:
                zipcode = matches[0]
                status = "recovered"
            elif len(matches) == 0:
                status = "outside_study_area"
            else:
                status = "ambiguous"

        assignment_counts[status] += 1

        records.append({
            "facility_id": str(record["facility_id"]),
            "name": record["name"],
            "zipcode": zipcode,
            "assignment_status": status
        })

    print("\nDog run ZIP assignment:")

    for status, count in assignment_counts.items():
        print(f"  {status}: {count:,}")

    dog_runs = spark.createDataFrame(
        records,
        schema="""
            facility_id STRING,
            name STRING,
            zipcode STRING,
            assignment_status STRING
        """
    )

    if dog_runs.count() != df.count():
        raise ValueError("Unexpected dog run record count.")

    FINAL_DIR.mkdir(parents=True, exist_ok=True)

    output_path = FINAL_DIR / "dog_runs_assigned"

    dog_runs.write.mode("overwrite").parquet(
        output_path.resolve().as_uri()
    )

    print(f"Saved dog run assignments to: {output_path}")


def calculate_service_proximity(zctas, services):
    """Find the nearest service of each type for every ZCTA."""

    print("\nCalculating nearest-service distances...")

    service_types = [
        "veterinary",
        "pet_store",
        "grooming"
    ]

    results = []

    for zcta in zctas.find().sort("zipcode", 1):

        zipcode = zcta["zipcode"]

        # Use the internal point as our geographic
        # reference location for each ZCTA.
        reference_point = zcta["internal_point"]

        record = {
            "zipcode": zipcode
        }

        for service_type in service_types:

            # Find the closest mapped service in this
            # category, regardless of ZIP boundaries.
            pipeline = [
                {
                    "$geoNear": {
                        "near": reference_point,
                        "distanceField": "distance_meters",
                        "spherical": True,
                        "key": "location",
                        "query": {
                            "service_type": service_type
                        }
                    }
                },
                {
                    "$limit": 1
                }
            ]

            nearest = next(
                services.aggregate(pipeline),
                None
            )

            if nearest is None:

                record[
                    f"nearest_{service_type}_km"
                ] = None

                record[
                    f"nearest_{service_type}_name"
                ] = None

                record[
                    f"nearest_{service_type}_id"
                ] = None

            else:

                # MongoDB returns distances in meters.
                # Convert to kilometers for our analysis.
                distance_km = (
                    nearest["distance_meters"] / 1000
                )

                record[
                    f"nearest_{service_type}_km"
                ] = round(distance_km, 3)

                record[
                    f"nearest_{service_type}_name"
                ] = nearest.get("name")

                record[
                    f"nearest_{service_type}_id"
                ] = nearest["_id"]

        results.append(record)

    expected_count = zctas.count_documents({})

    if len(results) != expected_count:
        raise ValueError(
            "Unexpected number of proximity records."
        )

    print(f"\nZCTAs analyzed: {len(results):,}")

    print("\nDistance summaries (kilometers):")

    for service_type in service_types:

        column = f"nearest_{service_type}_km"

        distances = [
            record[column]
            for record in results
            if record[column] is not None
        ]

        print(f"\n{service_type}:")

        if not distances:
            print("  No services found.")
            continue

        print(f"  Minimum: {min(distances):.3f} km")

        print(
            f"  Average: "
            f"{sum(distances) / len(distances):.3f} km"
        )

        print(f"  Maximum: {max(distances):.3f} km")

        print(
            f"  Missing distances: "
            f"{len(results) - len(distances):,}"
        )

    print("\nSample proximity records:")

    for record in results[:5]:
        print(record)

    print("\nService proximity analysis complete!")

    return results


def export_geospatial_results(
    spark, services, proximity_results
):
    """Bring our MongoDB results back into Spark."""

    print("\nExporting geospatial results...")

    FINAL_DIR.mkdir(parents=True, exist_ok=True)

    service_records = []

    # Flatten the MongoDB documents so they can be
    # used easily in Spark and Tableau.
    for service in services.find():

        coordinates = service["location"]["coordinates"]

        service_records.append({
            "service_id": service["_id"],
            # Convert BSON integers into native Python integers
            # so Spark accepts our schema.
            "osm_id": (
                int(service["osm_id"])
                if service.get("osm_id") is not None else None
            ),
            "osm_type": service["osm_type"],
            "service_type": service["service_type"],
            "name": service.get("name"),
            "reported_zipcode": service.get(
                "reported_zipcode"
            ),
            "assigned_zipcode": service.get(
                "assigned_zipcode"
            ),
            "assignment_status": service.get(
                "assignment_status"
            ),
            "latitude": coordinates[1],
            "longitude": coordinates[0],
            "street": service.get("street"),
            "house_number": service.get("house_number"),
            "city": service.get("city"),
            "source": service.get("source"),
            "overture_id": service.get("overture_id") or (service.get("matched_overture") or {}).get("overture_id")
        })

    # Convert our Python records into Spark DataFrames.
    service_schema = """
        service_id STRING,
        osm_id LONG,
        osm_type STRING,
        service_type STRING,
        name STRING,
        reported_zipcode STRING,
        assigned_zipcode STRING,
        assignment_status STRING,
        latitude DOUBLE,
        longitude DOUBLE,
        street STRING,
        house_number STRING,
        city STRING,
        source STRING,
        overture_id STRING
    """

    proximity_schema = """
        zipcode STRING,
        nearest_veterinary_km DOUBLE,
        nearest_veterinary_name STRING,
        nearest_veterinary_id STRING,
        nearest_pet_store_km DOUBLE,
        nearest_pet_store_name STRING,
        nearest_pet_store_id STRING,
        nearest_grooming_km DOUBLE,
        nearest_grooming_name STRING,
        nearest_grooming_id STRING
    """

    services_df = spark.createDataFrame(
        service_records,
        schema=service_schema
    )

    proximity_df = spark.createDataFrame(
        proximity_results,
        schema=proximity_schema
    )

    # Validate our records before saving the results.
    service_count = services_df.count()
    proximity_count = proximity_df.count()

    if service_count != services.count_documents({}):
        raise ValueError("Unexpected service record count.")

    if proximity_count != len(proximity_results):
        raise ValueError("Unexpected proximity record count.")

    if services_df.select("service_id").distinct().count() != service_count:
        raise ValueError("Repeated service identifiers.")

    if proximity_df.select("zipcode").distinct().count() != proximity_count:
        raise ValueError("Repeated proximity ZIP codes.")

    if services_df.filter(
        F.col("assignment_status").isNull()
    ).count() > 0:
        raise ValueError("Incomplete geographic assignments.")

    print(f"\nService records: {service_count:,}")
    print(f"Proximity records: {proximity_count:,}")

    datasets = {
        "osm_services_assigned": services_df,
        "service_proximity": proximity_df
    }

    for dataset_name, df in datasets.items():

        output_path = FINAL_DIR / dataset_name

        df.write.mode("overwrite").parquet(
            output_path.resolve().as_uri()
        )

        print(f"\nSaved dataset to: {output_path}")

        df.printSchema()
        df.show(5, truncate=25)

    print("\nGeospatial export complete!")


def main():

    client, database = connect_to_mongodb()
    spark = None

    try:
        spark = create_spark_session()

        zctas, services = initialize_collections(database)

        # Verify inputs before rebuilding our combined collection.
        if not OVERTURE_FILE.is_file():
            raise FileNotFoundError(OVERTURE_FILE)
        if not (PROCESSED_DIR / "osm_pet_services").exists():
            raise FileNotFoundError(PROCESSED_DIR / "osm_pet_services")

        # Only clear the new combined collection, not the original OSM data.
        if services.name != "combined_pet_services":
            raise RuntimeError("Unexpected service collection.")
        services.delete_many({})

        import_zcta_boundaries(spark, zctas)
        import_pet_services(spark, services)
        import_overture_services(services)

        # Assign services to their geographic ZCTAs.
        assign_services_to_zctas(zctas, services)

        # Remove only unambiguous cross-source duplicates.
        candidates = investigate_duplicate_services(services)
        remove_duplicate_services(services, candidates)

        # Recover missing dog run ZIPs and calculate accessibility.
        assign_dog_runs_to_zctas(spark, zctas)
        proximity_results = calculate_service_proximity(zctas, services)
        export_geospatial_results(spark, services, proximity_results)

        print("\nGeospatial pipeline complete!")

    finally:

        if spark is not None:
            spark.stop()

        client.close()


if __name__ == "__main__":
    main()
