# NYC Pet Services Demand Analysis

**Course:** CS-GY 6513 Big Data  
**Team:** Madison Policare (mcp9995), Kat Wongsrisoontorn (pw2313)

## Project Overview

This project explores the relationship between dog licensing demand, demographic characteristics and pet service availability across New York City. Our goal is to identify areas that may benefit from additional veterinary clinics, pet stores or grooming services.

We use public datasets, Spark-based data processing, MongoDB geospatial queries and machine learning to identify potential service gaps. Our results are exploratory indicators, not predictions of business profitability.

**Interactive dashboards:** [NYC Pet Services on Tableau Public](https://public.tableau.com/app/profile/kat.wongsrisoontorn/viz/NYCPetServices/Demand)

*See the project report for the full methodology, results and limitations.*

## Technology Stack

| Technology | Purpose |
|---|---|
| Python, requests, Osmium | Data acquisition and extraction |
| PySpark and Spark SQL | Profiling, cleaning, aggregation, joins and rankings |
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
| Vets, pet stores and groomers (OpenStreetMap) | 509 | [Geofabrik](https://download.geofabrik.de/north-america/us/new-york.html) |
| **Total** | **1,042,521** | |

Pet service data © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright), from the December 1, 2026 snapshot.

## Repository Structure

```text
nyc-pet-services/
├── src/
│   ├── 00_download_external.py
│   ├── 01_extract_osm.py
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

Development used Python 3.12, Java 17, Spark 4.3.0 and a local MongoDB server. Run commands from the repository root.

```bash
git clone https://github.com/policarem2/nyc-pet-services.git
cd nyc-pet-services
```

### Python environment

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

macOS/Linux (use Python 3.12):

```bash
python3.12 -m venv .venv
source .venv/bin/activate
```

Install dependencies:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### Windows Spark configuration

On Windows, writing Parquet needs Hadoop native binaries that match Spark's Hadoop version (3.5.0 in our environment). For an installation at `C:\hadoop`:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = (Get-Command python).Source
```

### MongoDB

Install and start a local MongoDB server before running the geospatial stage. The script uses `mongodb://localhost:27017/` and the database `nyc_pet_services`.

## Running the Pipeline

The committed Tableau CSVs can be used directly without installing Spark, MongoDB or downloading raw data. The following steps are for reproducing the backend.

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

The script downloads licensing, dog runs, Census, ZIP code areas and filtered animal-related 311 complaints for 2021–2025 in batches, retrying temporary failures. Existing downloads are not overwritten. Live datasets may change and produce different counts.

### 2. Extract OpenStreetMap services

Download the New York State PBF from [Geofabrik](https://download.geofabrik.de/north-america/us/new-york.html) and place it in `data/raw/osm/`. Our original file was `new-york-261201.osm.pbf`. If you use a different snapshot, update `OSM_FILE` in `src/01_extract_osm.py`. A newer snapshot will not necessarily reproduce our results.

```bash
python src/01_extract_osm.py
```

### 3. Run the analytical stages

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
| Profiling | Check row counts, columns, missing values and duplicates in all six sources |
| Cleaning | Fix ZIP codes and data types, remove duplicates and save as Parquet |
| Integration | Count dogs, dog runs and complaints per ZIP and add Census data |
| Geospatial | Match vets, pet stores, groomers and dog runs to ZIPs and find the nearest service |
| Metrics | Calculate services per 1,000 licensed dogs and which ZIPs can be ranked |
| Rankings | Score each ZIP separately for vets, pet stores and groomers |
| Clustering | Compare K-means models and group the ZIPs |
| Benchmarking | Time the same Spark job with 1 vs 4 threads at different data sizes |

**Note:** MongoDB keeps records from earlier runs. Clear it before rerunning with new data.

## Key Results

- 63,692 licensed dogs (active on December 31, 2025) across 221 ZIPs. 176 ZIPs had enough data to rank.
- Each ZIP gets a separate score (0–100) for vets, pet stores and groomers. Higher means more dogs, fewer services and a longer distance to the nearest one.
- Grooming has the biggest gap: 118 of the 176 ranked ZIPs have no mapped groomer.
- K-means split the ZIPs into two groups. The 72 underserved ZIPs average 1.35 mapped services per 1,000 licensed dogs, vs 9.05 in the 104 well-served ZIPs.
- Using 4 threads instead of 1 made Spark about 2.3× faster on all 777,627 cleaned license records.

### Top ZIP for Each Service

| Service | Top ZIP | Score |
|---|---|---:|
| Veterinary | 10473 | 84.95 |
| Pet store | 10465 | 85.90 |
| Grooming | 10463 | 90.86 |

10473, 10465 and 10467 (all in the Bronx) rank in the top 10 for vets, pet stores and groomers.

## Output Files

| File | Contents |
|---|---|
| `tableau/nyc_clustered_areas.csv` | Final dataset used by the dashboards |
| `tableau/cluster_summary.csv` | Average values for each cluster |
| `tableau/nyc_zip_preliminary.csv` | Dogs, complaints and Census data combined by ZIP (step 03) |
| `tableau/nyc_service_metrics.csv` | Adds service counts and distances (step 05) |
| `tableau/nyc_service_rankings.csv` | Adds opportunity scores and ranks (step 06) |
| `reports/profile_report.json` | Row counts, missing values and duplicates for each source |
| `reports/benchmark_results.csv` | Spark timings for 1 vs 4 threads |

**Note:** In `nyc_clustered_areas.csv`, `cluster` 0 = well served and 1 = underserved. ZIPs that weren't ranked have blank scores, ranks and clusters, not 0.

## Limitations

- Demand counts only licensed dogs. Many dogs aren't licensed and other pets aren't tracked, so counts are best used to compare ZIPs, and licensing rates may differ between neighborhoods.
- OpenStreetMap is incomplete, so some ZIPs with "no service" may have businesses that aren't mapped.
- Distances are straight lines, not travel times.
- 311 complaints show where people report problems, which isn't always where problems happen.