
"""
NYC Pet Services Demand Analysis

Extract relevant pet service locations from our
downloaded OpenStreetMap regional dataset.
"""

import json
from pathlib import Path
from collections import Counter

import osmium


OSM_FILE = Path("data/raw/osm/new-york-261201.osm.pbf")
OUTPUT_DIR = Path("data/raw/osm_pet_services")

# Approximate NYC bounding box with some extra room
# around the edges for nearby service locations.
SOUTH = 40.45
NORTH = 40.95
WEST = -74.30
EAST = -73.65


def identify_service_types(tags):
    """Identify which pet services an OSM element represents."""

    services = []

    if tags.get("amenity") == "veterinary":
        services.append("veterinary")

    if tags.get("shop") == "pet":
        services.append("pet_store")

    if (
        tags.get("shop") == "pet_grooming"
        or tags.get("craft") == "pet_grooming"
    ):
        services.append("grooming")

    return services


def within_study_bounds(latitude, longitude):
    """Check whether coordinates fall within our search area."""

    return (
        SOUTH <= latitude <= NORTH
        and WEST <= longitude <= EAST
    )


def get_coordinates(element):
    """Get coordinates from an OSM node or way."""

    # Nodes already have their own coordinates.
    if element.is_node():

        if element.location.valid():
            return element.location.lat, element.location.lon

    # Ways are made up of multiple nodes.
    # Use the center of their bounding box as an
    # approximate location for proximity analysis.
    elif element.is_way():

        coordinates = [
            (node.location.lat, node.location.lon)
            for node in element.nodes
            if node.location.valid()
        ]

        if coordinates:

            latitudes = [point[0] for point in coordinates]
            longitudes = [point[1] for point in coordinates]

            latitude = (
                min(latitudes) + max(latitudes)
            ) / 2

            longitude = (
                min(longitudes) + max(longitudes)
            ) / 2

            return latitude, longitude

    return None, None


def extract_pet_services():
    """Extract pet service records from the regional OSM file."""

    if not OSM_FILE.exists():
        raise FileNotFoundError(OSM_FILE)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_path = OUTPUT_DIR / "pet_services.json"
    temporary_path = OUTPUT_DIR / "pet_services.json.part"

    if output_path.exists():
        raise FileExistsError(
            f"Extracted dataset already exists: {output_path}"
        )

    print("\nExtracting OpenStreetMap pet services...")
    print(f"Source file: {OSM_FILE.name}")

    records = []
    service_counts = Counter()

    scanned_elements = 0
    matching_elements = 0
    missing_coordinates = 0
    outside_bounds = 0
    unsupported_relations = 0

    # Read the file incrementally and resolve node
    # locations so we can also process ways.
    reader = (
        osmium.FileProcessor(str(OSM_FILE))
        .with_locations("flex_mem")
    )

    for element in reader:

        scanned_elements += 1

        if scanned_elements % 1_000_000 == 0:
            print(
                f"Scanned {scanned_elements:,} elements | "
                f"Extracted {len(records):,} service records"
            )

        services = identify_service_types(element.tags)

        if not services:
            continue

        matching_elements += 1

        # Relations require more complex geometry processing.
        # Track them separately rather than silently ignoring them.
        if element.is_relation():
            unsupported_relations += 1
            continue

        latitude, longitude = get_coordinates(element)

        if latitude is None or longitude is None:
            missing_coordinates += 1
            continue

        if not within_study_bounds(latitude, longitude):
            outside_bounds += 1
            continue

        tags = dict(element.tags)

        # A location may offer more than one type of service.
        for service in services:

            record = {
                "osm_id": element.id,
                "osm_type": element.type_str(),
                "service_type": service,
                "name": tags.get("name"),
                "latitude": latitude,
                "longitude": longitude,
                "zipcode": tags.get("addr:postcode"),
                "street": tags.get("addr:street"),
                "house_number": tags.get("addr:housenumber"),
                "city": tags.get("addr:city"),
                "tags": tags
            }

            records.append(record)
            service_counts[service] += 1

    if not records:
        raise RuntimeError("No pet service records were extracted.")

    # Write to a temporary file first so an interrupted
    # extraction does not leave an incomplete final dataset.
    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(records, file, indent=2, ensure_ascii=False)

    temporary_path.replace(output_path)

    print("\nOSM extraction complete!")
    print(f"Total elements scanned: {scanned_elements:,}")
    print(f"Matching OSM elements: {matching_elements:,}")
    print(f"Unsupported relations: {unsupported_relations:,}")
    print(f"Missing coordinates: {missing_coordinates:,}")
    print(f"Outside search bounds: {outside_bounds:,}")
    print(f"Extracted service records: {len(records):,}")

    print("\nService distribution:")

    for service, count in service_counts.items():
        print(f"  {service}: {count:,}")

    print(f"\nSaved dataset to: {output_path}")


if __name__ == "__main__":
    extract_pet_services()
