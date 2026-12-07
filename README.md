
# NYC Pet Services Demand Analysis

**Course:** CS-GY 6513 Big Data  
**Team:** Madison Policare (mcp9995), Kat Wongsrisoontorn (pw2313)

## Project Overview

This project explores the relationship between dog licensing demand, demographic characteristics and pet service availability across New York City. Our goal is to identify areas that may benefit from additional veterinary clinics, pet stores or grooming services.

We use public datasets, Spark-based data processing, MongoDB geospatial queries and machine learning to identify potential service gaps. Our results are exploratory indicators, not predictions of business profitability.

To improve pet service coverage, we supplement OpenStreetMap with business locations from Overture Maps.

**Interactive dashboards:** [NYC Pet Services on Tableau Public](https://public.tableau.com/app/profile/kat.wongsrisoontorn/viz/NYCPetServices/Demand)

*See the project report for the full methodology, results and limitations.*

## Technology Stack

| Technology | Purpose |
|---|---|
| Python, requests, Osmium | Data acquisition and extraction |
| Overture Maps, Shapely | Supplementary service data and geometry extraction |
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
| Census ACS 5-year estimates, 2020-2024 | 33,772 | [U.S. Census Bureau](https://www.census.gov/data/developers/data-sets/acs-5year.html) |
| ZIP code areas | 221 | [NYC Open Data](https://data.cityofnewyork.us/d/35j5-n34v) |
| Animal-related 311 complaints, 2021-2025 | 188,601 | [NYC Open Data](https://data.cityofnewyork.us/d/erm2-nwe9) |
| OpenStreetMap pet services | 509 | [Geofabrik](https://download.geofabrik.de/north-america/us/new-york.html) |
| Overture Maps Places, regional extract | 703,378 | [Overture Maps](https://docs.overturemaps.org/guides/places/) |

The Overture regional extract includes all business categories. We extracted 2,173 relevant pet service records before applying confidence filtering.

### Data Attribution

OpenStreetMap data is copyright OpenStreetMap contributors and is available under the Open Database License (ODbL 1.0).

- https://www.openstreetmap.org/copyright
- https://opendatacommons.org/licenses/odbl/1-0/

Our original OpenStreetMap snapshot is dated December 1, 2026.

Overture Maps Places data was downloaded on December 7, 2026. Source records are available under CDLA Permissive 2.0, Apache 2.0 and CC0 1.0, depending on the original provider.

- https://docs.overturemaps.org/attribution/
- https://cdla.dev/permissive-2-0/
- https://www.apache.org/licenses/LICENSE-2.0
- https://creativecommons.org/publicdomain/zero/1.0/

Copyright 2024 Foursquare Labs, Inc. All rights reserved.

The source data was filtered, transformed, combined and deduplicated on December 7, 2026. Original source licensing information is retained in the extracted Overture records.

The combined service database remains subject to applicable source license and attribution requirements, including ODbL share-alike requirements where applicable.

## Repository Structure

```text
nyc-pet-services/
|-- src/
|   |-- 00_download_external.py
|   |-- 01_extract_osm.py
|   |-- 01_extract_overture.py
|   |-- ingest_profile.py
|   |-- 02_clean_data.py
|   |-- 03_aggregate_join.py
|   |-- 04_geospatial_analysis.py
|   |-- 05_service_metrics.py
|   |-- 06_service_rankings.py
|   |-- 07_clustering.py
|   |-- 08_benchmarking.py
|   `-- explore_*.py
|-- data/
|-- reports/
|-- tableau/
|-- requirements.txt
|-- .gitignore
`-- README.md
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

The script downloads licensing, dog runs, Census, ZIP code areas and filtered animal-related 311 complaints for 2021-2025 in batches, retrying temporary failures. Existing downloads are not overwritten.

If a download fails partway through, check the affected directory before rerunning. Live datasets may change and produce different counts.

### 2. Extract OpenStreetMap services

Download the New York State PBF from [Geofabrik](https://download.geofabrik.de/north-america/us/new-york.html) and place it in `data/raw/osm/`.

Our original file was `new-york-261201.osm.pbf`. If you use a different snapshot, update `OSM_FILE` in `src/01_extract_osm.py`. A newer snapshot will not necessarily reproduce our results.

```bash
python src/01_extract_osm.py
```

### 3. Extract supplementary Overture Maps services

Overture Maps supplements the original OpenStreetMap service locations with additional business records.

Create the output directory:

Windows PowerShell:

```powershell
New-Item -ItemType Directory -Force data/raw/overture
```

macOS/Linux:

```bash
mkdir -p data/raw/overture
```

Download Places data for our regional bounding box:

```bash
overturemaps download --bbox=-74.30,40.45,-73.65,40.95 -f geoparquet --type=place -o data/raw/overture/nyc_places.parquet
```

Extract relevant service categories:

```bash
python src/01_extract_overture.py
```

The extraction script uses Spark to filter veterinary clinics, animal hospitals, pet stores and groomers. Known closed businesses are excluded, and duplicate place IDs within each service category are removed.

Shapely converts WKB point geometries into latitude and longitude coordinates. The extracted records are saved to `data/raw/overture/pet_services.json`.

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
| Profiling | Check row counts, columns, missing values and duplicates in the six original sources |
| Cleaning | Fix ZIP codes and data types, remove duplicates and save as Parquet |
| Integration | Count likely distinct licensed dogs, dog runs and complaints per ZIP and add Census data |
| Geospatial | Combine OSM and Overture services, remove matching duplicates, assign ZIPs and find the nearest service |
| Metrics | Calculate services per 1,000 licensed dogs and which ZIPs can be ranked |
| Rankings | Score each ZIP separately for vets, pet stores and groomers |
| Clustering | Compare K-means models and group the ZIPs |
| Benchmarking | Time the same Spark job with 1 vs 4 threads at different data sizes |

The geospatial script rebuilds the combined pet service collection in MongoDB. The original OSM collection is not deleted.

### 5. Supplementary Service Integration

We extracted 2,173 relevant Overture service records from the regional Places dataset.

Overture records with confidence scores below 0.50 were excluded, leaving 1,934 supplementary records.

These records were combined with the 509 original OpenStreetMap records. MongoDB geospatial queries assigned service locations to ZIP code areas.

Potential duplicates were identified using:

- Matching normalized business names.
- Matching service categories.
- Locations within 50 meters of each other.

Cross-source pairs with matching ZIP assignments and no overlapping duplicate candidates were merged, retaining the OSM record and supplementary Overture information.

A total of 229 duplicate records were removed, leaving 2,214 regional service records. Of these, 1,454 were assigned to our study ZIPs. Locations outside the study ZIPs were retained for proximity calculations.

## Key Results

- 63,692 likely distinct licensed dogs active on December 31, 2025 across the study areas.
- 186,686 animal-related 311 complaints from 2021-2025 matched to the study ZIPs.
- 95 public dog facilities assigned to study ZIPs.
- 221 geographic areas, with 176 eligible for rankings and clustering.
- 1,454 mapped pet service records across 160 geographic areas.
- Each eligible ZIP receives a separate opportunity score from 0-100 for vets, pet stores and groomers. Higher scores indicate greater relative demand, lower mapped availability and longer distances to services.

### Service Coverage

| Service | OSM Only | OSM + Overture |
|---|---:|---:|
| Veterinary | 192 | 544 |
| Pet stores | 160 | 551 |
| Grooming | 114 | 359 |
| Total | 466 | 1,454 |

The supplementary dataset increased mapped service coverage by approximately 212%.

### Potential Service Gaps

| Service | Eligible ZIPs without mapped services |
|---|---:|
| Veterinary | 53 |
| Pet stores | 36 |
| Grooming | 50 |
| All three categories | 18 |

### Top ZIP for Each Service

| Service | Top ZIP | Score |
|---|---|---:|
| Veterinary | 11206 | 84.19 |
| Pet store | 10312 | 87.81 |
| Grooming | 10463 | 91.62 |

ZIP 10473 ranks in the top five for all three service categories.

### Clustering Results

K-means models with 2-5 clusters were evaluated using silhouette scores. The two-cluster model performed best, with a silhouette score of 0.4854.

| Characteristic | Cluster 0 | Cluster 1 |
|---|---:|---:|
| ZIPs | 117 | 59 |
| Average licensed dogs | 447.76 | 188.71 |
| Average median household income | $108,108.15 | $73,630.92 |
| Average services per 1,000 licenses | 27.32 | 11.60 |
| Average nearest vet distance (km) | 0.44 | 1.50 |
| Average nearest pet store distance (km) | 0.46 | 1.30 |
| Average nearest groomer distance (km) | 0.52 | 1.59 |

The lower-income cluster has lower mapped service availability and longer distances to pet services. These results describe neighborhood characteristics and do not establish causation.

### Benchmarking Results

Using 4 threads instead of 1 made Spark approximately 2.3 times faster on all 777,627 cleaned license records.

The benchmark measures a local Spark aggregation workload rather than the entire pipeline or a multi-machine deployment.

## Output Files

| File | Contents |
|---|---|
| `tableau/nyc_clustered_areas.csv` | Final dataset used by the dashboards |
| `tableau/cluster_summary.csv` | Average values for each cluster |
| `tableau/nyc_zip_preliminary.csv` | Dogs, complaints and Census data combined by ZIP |
| `tableau/nyc_service_metrics.csv` | Adds service counts and distances |
| `tableau/nyc_service_rankings.csv` | Adds opportunity scores and ranks |
| `reports/profile_report.json` | Row counts, missing values and duplicates for the original sources |
| `reports/benchmark_results.csv` | Spark timings for 1 vs 4 threads |

The analytical scripts export CSV files into `data/final/`. These files are copied into `tableau/` for visualization.

In `nyc_clustered_areas.csv`, cluster 0 represents relatively higher service availability and cluster 1 represents relatively lower service availability.

ZIPs that were not eligible for rankings have blank scores, ranks and clusters, not 0.

## Limitations

- Demand counts only licensed dogs. Many dogs are not licensed, other pets are not tracked and licensing rates may differ between neighborhoods.
- Licensing records do not contain a unique dog identifier. Matching dog characteristics provides an estimate of distinct dogs.
- OpenStreetMap and Overture Maps are incomplete. ZIPs without mapped services may still contain actual businesses.
- Overture confidence scores do not guarantee accurate business classifications or operating status.
- Duplicate matching may miss businesses with different names or slightly different locations.
- Distances are straight-line distances from ZIP representative points, not travel times.
- 311 complaints show where people report problems, which is not always where problems happen.
- Licensing, Census, complaint and service datasets represent different time periods.
- Opportunity scores are exploratory indicators rather than predictions of business success.
- Performance benchmarks were conducted locally rather than on a distributed multi-machine cluster.
