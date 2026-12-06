"""NYC Pet Services Demand Analysis - External Data Acquisition.

This is the extraction stage of our ETL pipeline. We use Python and APIs
to collect raw JSON and CSV data before cleaning and joining it in PySpark.
"""

import csv
import json
import os
import time
from pathlib import Path

import requests

RAW_DIR = Path("data/raw")
BASE_URL = "https://data.cityofnewyork.us/resource"

# Download in batches so we don't have to hold the entire dataset in memory.
BATCH_SIZE = 50000

# Five years of animal-related 311 complaints, ending with the
# year of our licensing reference date (December 31, 2025).
COMPLAINT_YEARS = range(2021, 2026)


def request_with_retries(url, params, attempts=5):
    """Request one batch, retrying temporary server errors."""

    for attempt in range(1, attempts + 1):
        try:
            response = requests.get(url, params=params, timeout=120)

            # NYC Open Data sometimes returns 5xx errors under load.
            if response.status_code < 500:
                response.raise_for_status()
                return response.json()

            error = f"HTTP {response.status_code}"

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError
        ) as exception:
            error = type(exception).__name__

        if attempt == attempts:
            raise RuntimeError(
                f"Request failed after {attempts} attempts: {error}"
            )

        # Wait longer after each failed attempt.
        wait_seconds = 10 * attempt
        print(f"  {error}; retrying in {wait_seconds} seconds...")
        time.sleep(wait_seconds)


def download_dataset(url, dataset_name, order_by, batch_size=BATCH_SIZE,
                     max_records=None, where=None):
    """Download paginated API records into separate JSON batch files."""
    output_dir = RAW_DIR / dataset_name
    if output_dir.exists() and any(output_dir.iterdir()):
        raise FileExistsError(f"{output_dir} already contains files.")
    output_dir.mkdir(parents=True, exist_ok=True)

    offset = 0
    batch_number = 0
    total_downloaded = 0

    while True:
        # Allow smaller downloads for testing and different input sizes.
        if max_records is not None:
            remaining = max_records - total_downloaded
            if remaining <= 0:
                break
            request_limit = min(batch_size, remaining)
        else:
            request_limit = batch_size

        # Pagination lets us retrieve records in a consistent order.
        params = {
            "$limit": request_limit,
            "$offset": offset,
            "$order": order_by
        }
        # Use a date filter when requesting a specific year of 311 data.
        if where is not None:
            params["$where"] = where

        records = request_with_retries(url, params)

        if not records:
            break

        # Separate JSON files can be read in parallel by Spark later on.
        output_file = output_dir / f"batch_{batch_number:05d}.json"
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(records, f)

        # Use the actual number of records in case the last batch is smaller.
        offset += len(records)
        batch_number += 1
        total_downloaded += len(records)
        print(f"{dataset_name}: {total_downloaded:,} records downloaded")

    print(f"Download complete: {dataset_name}")
    return total_downloaded


def download_bulk_csv(dataset_id, dataset_name):
    """Stream a large CSV export directly to disk."""
    url = (
        f"https://data.cityofnewyork.us/api/v3/views/"
        f"{dataset_id}/export.csv?accessType=DOWNLOAD"
    )
    output_dir = RAW_DIR / dataset_name
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / f"{dataset_name}.csv"
    temp_file = output_dir / f"{dataset_name}.csv.part"

    if output_file.exists() or temp_file.exists():
        raise FileExistsError(f"Download files already exist in {output_dir}")

    bytes_downloaded = 0
    print(f"Requesting bulk export for {dataset_name}...", flush=True)

    # 311 is much larger than our other datasets, so we stream it in
    # 1 MiB chunks instead of loading the whole response into memory.
    with requests.get(url, stream=True, timeout=(30, 300)) as response:
        response.raise_for_status()
        with open(temp_file, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
                    bytes_downloaded += len(chunk)
                    print(
                        f"{dataset_name}: "
                        f"{bytes_downloaded / (1024 ** 2):,.2f} MiB downloaded",
                        end="\r", flush=True
                    )

    # Keep the .part extension until the download finishes successfully.
    temp_file.rename(output_file)
    print(f"\nDownload complete: {dataset_name}")
    return output_file


def download_census_data(year=2024):
    """Download population, household counts and income from the ACS."""

    output_dir = RAW_DIR / "census"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / f"acs_{year}.csv"
    temp_file = output_dir / f"acs_{year}.csv.part"

    # Check for existing files before requesting an API key.
    if output_file.exists() or temp_file.exists():
        raise FileExistsError("Census download files already exist.")

    # Keep the API key outside the source code and Git repository.
    api_key = os.getenv("CENSUS_API_KEY")

    if not api_key:
        raise ValueError("CENSUS_API_KEY is not configured.")

    url = f"https://api.census.gov/data/{year}/acs/acs5"

    # Census ZCTAs approximate ZIP codes for our later Spark SQL joins.
    # B01003: population, B11001: households, B19013: median income.
    params = {
        "get": "NAME,B01003_001E,B11001_001E,B19013_001E",
        "for": "zip code tabulation area:*",
        "key": api_key
    }

    print("Requesting Census demographic data...")

    response = requests.get(url, params=params, timeout=120)

    if response.status_code != 200:
        raise RuntimeError(
            f"Census API returned HTTP {response.status_code}"
        )

    try:
        records = response.json()
    except ValueError:
        raise RuntimeError(
            "Census did not return JSON. Check API key activation."
        ) from None

    # The first row contains column names, so we can write the response
    # directly to CSV and leave the cleaning for Spark.
    with open(temp_file, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerows(records)

    temp_file.rename(output_file)

    print(f"Census: {len(records) - 1:,} records downloaded")
    print(f"Download complete: {output_file}")

    return output_file


def download_osm_data():
    """Download pet service locations using the Overpass API."""
    url = "https://overpass.osm.ch/api/interpreter"

    # Search NYC for vets, pet stores and groomers. Include nodes, ways
    # and relations so we get points as well as mapped buildings/areas.
    query = """
    [out:json][timeout:180];
    area["boundary"="administrative"]["wikidata"="Q60"]->.nyc;
    (
        nwr["amenity"="veterinary"](area.nyc);
        nwr["shop"="pet"](area.nyc);
        nwr["shop"="pet_grooming"](area.nyc);
    );
    out center;
    """
    output_dir = RAW_DIR / "osm"
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "pet_services.json"
    temp_file = output_dir / "pet_services.json.part"

    if output_file.exists() or temp_file.exists():
        raise FileExistsError("OpenStreetMap download files already exist.")

    headers = {
        "User-Agent": "NYU-Pet-Services-Academic-Project/1.0",
        "Accept": "application/json"
    }
    print("Requesting OpenStreetMap pet services...")
    response = requests.post(
        url, data={"data": query}, headers=headers, timeout=(30, 240)
    )
    if response.status_code != 200:
        print("Status code:", response.status_code)
        print("Response preview:", response.text[:500])
    response.raise_for_status()
    records = response.json()

    if "elements" not in records or records.get("remark"):
        raise RuntimeError("Unexpected or incomplete Overpass response.")
    if not records["elements"]:
        raise RuntimeError("Overpass returned no pet service locations.")

    # Keep the nested JSON so we can practice working with arrays and
    # nested fields in PySpark. Coordinates will support spatial analysis.
    with open(temp_file, "w", encoding="utf-8") as f:
        json.dump(records, f, ensure_ascii=False)

    temp_file.rename(output_file)
    print(f"OpenStreetMap: {len(records['elements']):,} elements downloaded")
    print(f"Download complete: {output_file}")
    return output_file



def download_311_year(year, max_records=None):
    """Download relevant animal-related 311 complaints."""

    # NYC separates its historical and recent 311 datasets.
    if year < 2020:
        dataset_id = "76ig-c548"
    else:
        dataset_id = "erm2-nwe9"

    url = f"{BASE_URL}/{dataset_id}.json"

    # Complaint categories identified during our exploratory analysis.
    complaint_types = [
        "Dead Animal",
        "Animal-Abuse",
        "Animal in a Park",
        "Unsanitary Animal Pvt Property",
        "Unleashed Dog",
        "Illegal Animal Kept as Pet",
        "Pet Shop",
        "Illegal Animal Sold",
        "Animal Facility - No Permit",
        "Unsanitary Animal Facility"
    ]

    # Additional complaints identified through their descriptors.
    complaint_descriptors = [
        ("Noise", "Noise, Barking Dog (NR5)"),
        ("Dirty Condition", "Dog Waste"),
        ("Food Establishment", "Pet/Animal"),
        ("Noise", "Noise, Other Animals (NR6)"),
        ("Highway Condition", "Dead Animal"),
        ("Consumer Complaint", "Pet Store"),
        ("Noise", "Dog"),
        ("Violation of Park Rules", "Dog Off Leash")
    ]

    # Format the complaint categories for the API query.
    type_values = ", ".join(
        f"'{category}'" for category in complaint_types
    )

    type_filter = f"complaint_type IN ({type_values})"

    descriptor_filters = []

    for complaint_type, descriptor in complaint_descriptors:
        condition = (
            f"(complaint_type = '{complaint_type}' AND "
            f"descriptor = '{descriptor}')"
        )

        descriptor_filters.append(condition)

    descriptor_filter = " OR ".join(descriptor_filters)

    # Filter by year and relevant complaint categories at the source.
    # This avoids downloading millions of unrelated records.
    where = (
        f"created_date >= '{year}-01-01T00:00:00' AND "
        f"created_date < '{year + 1}-01-01T00:00:00' AND "
        f"({type_filter} OR {descriptor_filter})"
    )

    dataset_name = f"311/{year}"

    if max_records is not None:
        dataset_name = f"311_filtered_test/{year}"

    # Use smaller batches because previous 311 requests timed out.
    return download_dataset(
        url=url,
        dataset_name=dataset_name,
        order_by="unique_key",
        batch_size=2000,
        max_records=max_records,
        where=where
    )



def download_nyc_zctas():
    """Download NYC geographic boundaries for our study area."""

    url = f"{BASE_URL}/35j5-n34v.json"

    # Use the official NYC ZCTA dataset instead of
    # assuming every ZIP in our licensing data is in NYC.
    return download_dataset(
        url=url,
        dataset_name="nyc_zctas",
        order_by=":id",
        batch_size=500
    )

def download_dog_licensing():
    """Download NYC dog licensing records."""

    return download_dataset(
        url=f"{BASE_URL}/nu7n-tubp.json",
        dataset_name="dog_licensing",
        order_by=":id",
        batch_size=BATCH_SIZE
    )


def download_dog_runs():
    """Download NYC public dog facility records."""

    return download_dataset(
        url=f"{BASE_URL}/hxx3-bwgv.json",
        dataset_name="dog_runs",
        order_by="objectid",
        batch_size=20
    )

def main():
    """Acquire the API datasets used in our final analysis."""

    print("\nNYC Pet Services - Data Acquisition")

    # Download each dataset separately so existing raw
    # data is protected from accidental overwrites.
    datasets = [
        ("Dog licensing", download_dog_licensing),
        ("Dog runs", download_dog_runs),
        ("Census demographics", download_census_data),
        ("NYC ZCTA boundaries", download_nyc_zctas)
    ]

    # Download each 311 year separately so a timeout only
    # affects one year and existing years are preserved.
    for year in COMPLAINT_YEARS:
        datasets.append((
            f"{year} animal-related complaints",
            lambda year=year: download_311_year(year)
        ))

    for dataset_name, download_function in datasets:

        print(f"\nProcessing: {dataset_name}")

        try:
            download_function()

        except FileExistsError as error:
            print(f"Skipped: {error}")
            print("Existing files were preserved.")

    # OSM is acquired separately using a local PBF extract
    # because our Overpass API requests were unsuccessful.
    print("\nOpenStreetMap acquisition:")
    print("Download the New York State PBF from:")
    print(
        "https://download.geofabrik.de/"
        "north-america/us/new-york.html"
    )
    print("Place the PBF file in data/raw/osm/")
    print("Our analysis used new-york-261201.osm.pbf")
    print("Then run: python src/01_extract_osm.py")

    print("\nAPI acquisition workflow finished.")
    print("Verify all raw datasets before running profiling.")


if __name__ == "__main__":
    main()