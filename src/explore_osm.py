
"""
NYC Pet Services Demand Analysis
Exploring our downloaded OpenStreetMap dataset.
"""

from pathlib import Path
import osmium

OSM_FILE = Path("data/raw/osm/new-york-261201.osm.pbf")


def inspect_osm_file():
    """Check that we can read our downloaded OSM file."""

    if not OSM_FILE.exists():
        raise FileNotFoundError(OSM_FILE)

    print("\nInspecting OpenStreetMap file...")

    file_size = OSM_FILE.stat().st_size / (1024 ** 2)

    print(f"File: {OSM_FILE.name}")
    print(f"File size: {file_size:.2f} MiB")

    # Read the file incrementally instead of loading
    # the entire dataset into memory.
    reader = osmium.FileProcessor(str(OSM_FILE))

    print("\nFirst 10 OSM elements:")

    for index, element in enumerate(reader):

        print(
            f"ID: {element.id} | "
            f"Type: {element.type_str()} | "
            f"Tags: {dict(element.tags)}"
        )

        if index == 9:
            break

    print("\nOSM file read successfully!")


if __name__ == "__main__":
    inspect_osm_file()
