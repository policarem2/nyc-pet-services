# NYC Pet Services Demand Analysis

**Course:** CS-GY 6513 Big Data  
**Team:** Madison Policare (mcp9995), Kat Wongsrisoontorn (pw2313)

## Project Overview

This project explores the relationship between dog licensing demand, demographic characteristics, and pet service availability across New York City. Our goal is to identify areas that may benefit from additional veterinary clinics, pet stores, or grooming services.

We use public datasets, Spark-based data processing, MongoDB geospatial queries, and machine learning to identify potential service gaps. Our results are exploratory indicators, not predictions of business profitability.

**Interactive dashboards:** [NYC Pet Services on Tableau Public](https://public.tableau.com/app/profile/kat.wongsrisoontorn/viz/NYCPetServices/Demand)

*See the [project report](https://docs.google.com/document/d/1amghYt9XxdDhhXgXMtptAmwlSTaMTXyEt9j0p4bqq7c/edit?usp=sharing) for the full methodology, results, and limitations.*

## Technology Stack

| Technology | Purpose |
|---|---|
| Python, requests, Osmium | Data acquisition and extraction |
| overturemaps and Shapely | Business location data and coordinate extraction |
| PySpark and Spark SQL | Profiling, cleaning, aggregation, joins, and rankings |
| Parquet | Typed, column-oriented data storage |
| MongoDB and PyMongo | Indexed geospatial queries |
| Spark MLlib | K-means clustering and evaluation |
| Tableau | Geographic and analytical visualizations |

## Data Sources

| Dataset | Original records | Source |
|---|---:|---|
| Dog licensing | 819,323 | [NYC Open Data](https://data.cityofnewyork.us/d/nu7n-tubp) |
| Dog runs and off-leash areas | 95 | [NYC Open Data](https://data.cityofnewyork.us/d/hxx3-bwgv) |
| Census ACS 5-year estimates, 2020–2024 | 33,772 | [U.S. Census Bureau](https://www.census.gov/data/developers/data-sets/acs-5year.html) |
| ZIP code areas | 221 | [NYC Open Data](https://data.cityofnewyork.us/d/35j5-n34v) |
| Animal-related 311 complaints, 2021–2025 | 188,601 | [NYC Open Data](https://data.cityofnewyork.us/d/erm2-nwe9) |
| OpenStreetMap pet services | 509 | [Geofabrik](https://download.geofabrik.de/north-america/us/new-york/) |
| Businesses in the NYC area | 703,378 | [Overture Maps](https://docs.overturemaps.org/guides/places/) |
| **Total** | **1,745,899** | |

OpenStreetMap and Overture were combined, and duplicates and low-confidence records were removed. The final dataset had 1,454 pet services in NYC.

Pet service data © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright) (December 1, 2026 snapshot) and [Overture Maps](https://docs.overturemaps.org/attribution/) (downloaded December 7, 2026), including data © 2024 Foursquare Labs, Inc.

## Repository Structure

```text
nyc-pet-services/
├── src/
│   ├── 00_download_external.py
│   ├── 01_extract_osm.py
│   ├── 01_extract_overture.py
│   ├── ingest_profile.py
│   ├── 02_clean_data.py
│   ├── 03_aggregate_join.py
│   ├── 04_geospatial_analysis.py
│   ├── 05_service_metrics.py
│   ├── 06_service_rankings.py
│   ├── 07_clustering.py
│   ├── 08_benchmarking.py
│   └── explore_*.py      # Early exploration, not needed for the pipeline
├── data/                 # Created by the pipeline
├── reports/
├── tableau/
├── requirements.txt
├── .gitignore
└── README.md
```

## Environment Setup

Development used Python 3.12, Java 17, Spark 4.3.0, and a local MongoDB server. Run commands from the repository root.

```bash
git clone https://github.com/policarem2/nyc-pet-services.git
cd nyc-pet-services
```

### Python environment

macOS/Linux (use Python 3.12):

```bash
python3.12 -m venv .venv
source .venv/bin/activate
```

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### Spark configuration

Spark must use the same Python as the virtual environment.

macOS/Linux:

```bash
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python"
```

Windows PowerShell:

Writing Parquet on Windows also needs Hadoop native binaries that match Spark's Hadoop version (3.5.0 in our environment). For an installation at `C:\hadoop`:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = (Get-Command python).Source
```

### MongoDB

Install and start a local MongoDB server before running the geospatial stage. The script uses `mongodb://localhost:27017/` and the database `nyc_pet_services`.

## Running the Pipeline

The committed Tableau CSVs can be used directly without installing Spark or MongoDB or downloading raw data. The following steps are for reproducing the backend.

### 1. Acquire API datasets

A [Census API key](https://api.census.gov/data/key_signup.html) is required when downloading a new Census CSV. Set it in your terminal and never commit it.

macOS/Linux:

```bash
export CENSUS_API_KEY="YOUR_API_KEY"
```

Windows PowerShell:

```powershell
$env:CENSUS_API_KEY = "YOUR_API_KEY"
```

```bash
python src/00_download_external.py
```

The script downloads licensing, dog runs, Census, ZIP code areas, and filtered animal-related 311 complaints for 2021–2025 in batches, retrying temporary failures. Existing downloads are not overwritten.

If a download fails partway through, check the affected directory before rerunning. Live datasets may change and produce different counts.

### 2. Extract OpenStreetMap services

Download the New York State PBF from [Geofabrik](https://download.geofabrik.de/north-america/us/new-york/) and place it in `data/raw/osm/`.

The file used was `new-york-261201.osm.pbf`. If you use a different snapshot, update `OSM_FILE` in `src/01_extract_osm.py`. A newer snapshot will not necessarily reproduce our results.

```bash
python src/01_extract_osm.py
```

### 3. Extract Overture Maps services

Create the output directory:

macOS/Linux:

```bash
mkdir -p data/raw/overture
```

Windows PowerShell:

```powershell
New-Item -ItemType Directory -Force data/raw/overture
```

Download Places data for our regional bounding box:

```bash
overturemaps download --bbox=-74.30,40.45,-73.65,40.95 -f geoparquet --type=place -o data/raw/overture/nyc_places.parquet
```

Extract relevant service categories:

```bash
python src/01_extract_overture.py
```

The extraction script uses Spark to filter veterinary clinics, animal hospitals, pet stores, and groomers. Known closed businesses are excluded, and duplicate place IDs within each service category are removed.

The extracted records are saved to `data/raw/overture/pet_services.json`.

The download command uses the available Overture release, so later downloads may produce different results.

### 4. Run the analytical stages

Run these in order after acquiring the raw data and starting MongoDB:

```bash
python src/ingest_profile.py
python src/02_clean_data.py
python src/03_aggregate_join.py
python src/04_geospatial_analysis.py
python src/05_service_metrics.py
python src/06_service_rankings.py
python src/07_clustering.py
python src/08_benchmarking.py
```

| Stage | Purpose |
|---|---|
| Profiling | Check row counts, columns, missing values, and duplicates in the raw data |
| Cleaning | Fix ZIP codes and data types, remove duplicates, and save as Parquet |
| Integration | Count licensed dogs, dog runs, and complaints per ZIP and add Census data |
| Geospatial | Combine OpenStreetMap and Overture, match services and dog runs to ZIPs, and find the nearest service |
| Metrics | Calculate services per 1,000 licensed dogs and decide which ZIPs can be ranked |
| Rankings | Score each ZIP separately for vets, pet stores, and groomers |
| Clustering | Compare K-means models and group the ZIPs |
| Benchmarking | Time the same Spark job with 1 vs 4 threads at different data sizes |

## Key Results

The data covers 63,692 licensed dogs (active on December 31, 2025) across 221 ZIPs, and 176 ZIPs were ranked.

Top ZIP for each service, scored from 0 to 100. A higher score means more dogs, fewer services, and longer distances.

| Service | Top ZIP | Borough | Score |
|---|---|---|---:|
| Veterinary | 11206 | Brooklyn | 84.19 |
| Pet store | 10312 | Staten Island | 87.81 |
| Grooming | 10463 | Bronx | 91.62 |

- 10473 in the Bronx ranks in the top five for all three services.
- Most licensed dogs are in Manhattan (35%) and Brooklyn (28%). The top ZIP is 10025 on the Upper West Side.
- 18 ranked ZIPs, 11 of them in Queens, have no mapped vet, pet store, or groomer.
- K-means found 59 underserved ZIPs, mostly in Queens and the Bronx.
- Using 4 threads instead of 1 made Spark about 2.3× faster on all 777,627 cleaned license records.

## Output Files

| File | Contents |
|---|---|
| `tableau/nyc_clustered_areas.csv` | Final dataset used by the dashboards |
| `tableau/cluster_summary.csv` | Average values for each cluster |
| `tableau/nyc_zip_preliminary.csv` | Licensed dogs, dog runs, complaints, and Census data by ZIP |
| `tableau/nyc_service_metrics.csv` | Adds service counts and distances |
| `tableau/nyc_service_rankings.csv` | Adds opportunity scores and ranks |
| `reports/profile_report.json` | Row counts, missing values, and duplicates in the raw data |
| `reports/benchmark_results.csv` | Spark timings for 1 vs 4 threads |

**Note:** In `nyc_clustered_areas.csv`, cluster 0 = well served and 1 = underserved. Unranked ZIPs are blank, not 0.

## Limitations

- Demand counts only licensed dogs. Many dogs are not licensed, other pets are not tracked, and licensing rates may differ between neighborhoods.
- Licenses have no dog ID, so the dog count is an estimate based on matching dog details.
- OpenStreetMap and Overture are incomplete, so some ZIPs with no mapped services may still have businesses.
- Duplicate matching may miss businesses with different names or slightly different locations.
- Distances are straight lines from the center of each ZIP, not travel times.
- 311 complaints show where people report problems, which is not always where problems happen.
