
"""
NYC Pet Services Demand Analysis
Exploring NYC 311 complaint categories before downloading.
"""

import requests

URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"


def explore_complaint_types():
    """Find potentially relevant animal complaint categories."""

    # Use the API to filter and group records before downloading.
    # This avoids transferring millions of unrelated complaints.
    params = {
        "$select": "complaint_type, count(*) AS record_count",

        "$where": (
            "created_date >= '2024-01-01T00:00:00' AND "
            "created_date < '2025-01-01T00:00:00' AND "
            "("
            "lower(complaint_type) like '%animal%' OR "
            "lower(complaint_type) like '%dog%' OR "
            "lower(complaint_type) like '%pet%'"
            ")"
        ),

        "$group": "complaint_type",
        "$order": "record_count DESC",
        "$limit": 500
    }

    print("\nSearching for animal-related complaint categories...")

    response = requests.get(
        URL,
        params=params,
        timeout=(30, 120)
    )

    response.raise_for_status()

    records = response.json()

    total = 0

    print("\nPotential complaint categories:")
    print("-" * 60)

    for record in records:
        complaint_type = record["complaint_type"]
        count = int(record["record_count"])

        print(f"{complaint_type}: {count:,}")

        total += count

    print("-" * 60)
    print(f"Total matching records: {total:,}")


def explore_animal_descriptors():
    """Find animal-related complaints under broader categories."""

    params = {
        "$select": (
            "complaint_type, descriptor, "
            "count(*) AS record_count"
        ),

        "$where": (
            "created_date >= '2024-01-01T00:00:00' AND "
            "created_date < '2025-01-01T00:00:00' AND "
            "("
            "lower(descriptor) like '%animal%' OR "
            "lower(descriptor) like '%dog%' OR "
            "lower(descriptor) like '%pet%'"
            ") AND NOT ("
            "lower(complaint_type) like '%animal%' OR "
            "lower(complaint_type) like '%dog%' OR "
            "lower(complaint_type) like '%pet%'"
            ")"
        ),

        "$group": "complaint_type, descriptor",
        "$order": "record_count DESC",
        "$limit": 500
    }

    print("\nSearching for additional animal-related descriptors...")

    response = requests.get(
        URL,
        params=params,
        timeout=(30, 120)
    )

    response.raise_for_status()

    records = response.json()

    total = 0

    for record in records:
        complaint_type = record["complaint_type"]
        descriptor = record.get("descriptor", "")
        count = int(record["record_count"])

        print(f"{complaint_type} | {descriptor}: {count:,}")

        total += count

    print("-" * 60)
    print(f"Additional matching records returned: {total:,}")


if __name__ == "__main__":
    explore_animal_descriptors()
