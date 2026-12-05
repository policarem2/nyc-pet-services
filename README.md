# NYC Pet Services Demand Analysis

## Project Overview

This project explores the relationship between dog licensing demand, demographic characteristics and pet service availability across New York City. Our goal is to identify areas that may benefit from additional veterinary clinics, pet stores or grooming services.

We use public datasets, Spark-based data processing, MongoDB geospatial queries and machine learning to identify potential service gaps. Our results are exploratory indicators, not predictions of business profitability.

Developed by Madison Policare and Kat Wongsrisoontorn for the Big Data course at NYU Tandon School of Engineering.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python, requests, Osmium | Data acquisition and extraction |
| PySpark and Spark SQL | Profiling, cleaning, aggregation, joins and rankings |
| Parquet | Typed, column-oriented data storage |
| MongoDB and PyMongo | Indexed geospatial queries |
| Spark MLlib | K-means clustering and evaluation |
| Tableau | Geographic and analytical visualizations |
| Git/GitHub | Version control and collaboration |

## Data Sources

| Dataset | Original records | Source |
|---|---:|---|
| Dog licensing | 819,323 | [NYC Open Data](https://data.cityofnewyork.us/d/nu7n-tubp) |
| Dog recreation facilities | 95 | [NYC Open Data](https://data.cityofnewyork.us/d/hxx3-bwgv) |
| ACS 2024 five-year estimates | 33,772 | [Census API](https://api.census.gov/data/2024/acs/acs5) |
| ZCTA boundaries | 221 | [NYC Open Data](https://data.cityofnewyork.us/d/35j5-n34v) |
| Animal-related 311 complaints, 2021–2025 | 188,601 | [NYC Open Data](https://data.cityofnewyork.us/d/erm2-nwe9) |
| Pet service locations | 509 | [Geofabrik New York extract](https://download.geofabrik.de/north-america/us/new-york.html) |
| **Total** | **1,042,521** | |

OpenStreetMap data © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright). The original OSM snapshot was dated December 1, 2026. Counts above describe the original analytical inputs, excluding test downloads and the full OSM PBF.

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
│   ├── explore_311.py
│   ├── explore_osm.py
│   ├── explore_licensing.py
│   └── explore_active_licenses.py
├── data/                 # Generated locally; not committed
│   ├── raw/
│   ├── processed/
│   └── final/
├── reports/
│   ├── profile_report.json
│   └── benchmark_results.csv
├── tableau/              # Shared analytical CSV files
├── docs/
├── notebooks/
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

For an existing clone, switch to `main` and pull the latest changes.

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

Install dependencies and verify versions:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python --version
java -version
```

### Windows Spark configuration

Our Windows environment required compatible Hadoop native binaries to write Parquet successfully. For an existing installation at `C:\hadoop`:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = (Get-Command python).Source
```

The Hadoop binaries must match the Hadoop version used by Spark (3.5.0 in our development environment). These settings apply to the current terminal session. An old Anaconda startup error remained in our environment but did not prevent the tested jobs from completing.

### MongoDB

Install and start a local MongoDB server before running the geospatial stage. The script uses `mongodb://localhost:27017/` and the database `nyc_pet_services`.

Verify the connection:

```bash
python -c "from pymongo import MongoClient; print(MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=5000).admin.command('ping'))"
```

## Running the Pipeline

The committed Tableau CSVs can be used directly without installing Spark, MongoDB or downloading raw data. The following steps are for reproducing the backend.

### 1. Acquire API datasets

A Census API key is required when downloading a new Census CSV. Request a key from the [Census Bureau](https://api.census.gov/data/key_signup.html) and set it in your terminal.

Windows PowerShell:

```powershell
$env:CENSUS_API_KEY = "YOUR_API_KEY"
```

macOS/Linux:

```bash
export CENSUS_API_KEY="YOUR_API_KEY"
```

Never commit API keys.

```bash
python src/00_download_external.py
```

The script downloads licensing, dog runs, Census, ZCTA boundaries and filtered animal-related 311 complaints for 2021–2025, one folder per year under `data/raw/311/`. Licensing is downloaded in batches of 50,000 and 311 in batches of 2,000. The 311 query filters exact complaint types and descriptors at the source instead of downloading the full historical dataset. Requests that fail with a temporary server error or timeout are retried up to five times. Each year's downloaded count matched the API's own count for the same filter.

Existing nonempty download directories and Census files are preserved. An interrupted download may also be skipped, so inspect partial files before restarting. Live datasets may change and produce different counts.

### 2. Extract OpenStreetMap services

Overpass requests were unsuccessful, so we switched to a local Geofabrik PBF extract.

Download the New York State PBF from the [Geofabrik download page](https://download.geofabrik.de/north-america/us/new-york.html) and place it in `data/raw/osm/`.

Our original file was `new-york-261201.osm.pbf` (approximately 476 MiB). If that dated snapshot is unavailable, update `OSM_FILE` in `src/01_extract_osm.py` to match the downloaded filename. A newer snapshot will not necessarily reproduce the original results.

```bash
python src/01_extract_osm.py
```

The script scans OSM elements using Osmium, filters relevant service tags and geographic bounds, and writes `data/raw/osm_pet_services/pet_services.json`. It preserves nodes and ways, approximates way locations using bounding-box midpoints and skips relations. Existing extracted output is protected from overwrites.

### 3. Run the analytical stages

Execute these commands in order after acquiring the raw data and starting MongoDB:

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
| Profiling | Inspect schemas, counts, partitions, nulls and duplicates across six sources |
| Cleaning | Standardize ZIP codes, cast values, remove duplicates and write Parquet |
| Integration | Aggregate licensing, facilities and complaints; join demographics to ZCTAs |
| Geospatial | Assign OSM services to ZCTAs and calculate nearest-service distances |
| Metrics | Calculate normalized service availability and analytical eligibility |
| Rankings | Calculate separate opportunity scores for vets, stores and groomers |
| Clustering | Standardize features, compare K-means models and export cluster assignments |
| Benchmarking | Compare cached Spark aggregation across input sizes and thread counts |

The exploration scripts document earlier investigations and are not required for the main pipeline. The analytical scripts overwrite their generated output datasets. MongoDB imports use upserts; if source data changes, use a clean project database to avoid stale records.

## Results

### Data quality and integration

| Dataset | Raw records | Cleaned records | Exact duplicate excess |
|---|---:|---:|---:|
| Dog licensing | 819,323 | 777,627 | 41,300 |
| Dog runs | 95 | 95 | 0 |
| Census | 33,772 | 33,772 | 0 |
| 311 complaints, 2021–2025 | 188,601 | 188,601 | 0 |
| OSM services | 509 | 509 | 0 |
| ZCTA boundaries | 221 | 221 in study frame | 0 |

OSM profiling excludes the nested `tags` field. An additional 396 licensing records were removed for invalid or missing ZIPs. Fourteen dog facilities lacked valid ZIPs; the geospatial stage recovers their ZIPs from their locations.

Licensing records were filtered to those active on December 31, 2025. We removed matching records while excluding `extract_year` from the comparison. Early renewals can leave two licenses active for the same dog on the reference date, so we then kept one license per dog, identified by name, sex, birth year, breed and ZIP (the data has no dog ID).

| Licensing stage | Records |
|---|---:|
| Cleaned historical records | 777,627 |
| Active on reference date | 100,047 |
| Distinct active records | 65,617 |
| After removing overlapping renewals | 63,902 |
| Matched to study frame | 63,692 |

The integrated dataset contains 221 geographic areas, 22 columns and 186,686 animal-related complaints from 2021–2025. Complaint counts are five-year totals. There are 30 missing income estimates and 27 zero-population areas. 1,764 complaints lacked a valid ZIP and 151 fell outside the study frame.

The 311 categories are consistent across years, but 2021 has far fewer dead-animal and dog-waste reports than later years, which likely reflects how those complaints were recorded that year.

### Geospatial analysis

MongoDB uses `2dsphere` indexes, `$geoIntersects` for spatial assignment and `$geoNear` for nearest-service searches. We recovered 243 of 254 missing or invalid OSM ZIPs and assigned 466 of 509 service records to the study frame. All 509 records remain available for proximity searches.

| Service | Assigned records | Mean nearest distance (km) | Eligible areas with no mapped local service |
|---|---:|---:|---:|
| Veterinary | 192 | 1.469 | 102 |
| Pet store | 160 | 1.541 | 89 |
| Grooming | 114 | 2.159 | 118 |

Distances are unweighted averages across all 221 areas. Availability-gap counts refer to the 176 eligible areas. All 663 nearest-service searches returned results.

Dog runs keep their reported ZIP when it is valid. For the 14 without one, we take a point inside each run's boundary and use `$geoIntersects` to find its ZCTA. All 95 dog runs are matched, and the final datasets use these counts. The preliminary integration export still reflects the 81 runs with reported ZIPs, since it is created before the geospatial stage.

### Opportunity rankings

Rankings require positive population, at least 50 active licensing records and inclusion in the study scope. ZIP 07305 (Jersey City) is explicitly excluded. All 221 areas remain in the comprehensive exports, but only 176 receive rankings and clusters.

For each service type, Spark `percent_rank()` calculates relative demand (licensing count), scarcity (low services per 1,000 licenses) and proximity disadvantage (greater nearest-service distance).

Many areas have no mapped service of a given type and tie on availability. Since `percent_rank()` gives tied values their lowest position, scarcity is calculated as 1 − `percent_rank()` over availability in ascending order. Areas with no local service therefore all receive a scarcity value of 1, and all three components range from 0 to 1.

```text
Opportunity score = 100 × (demand + scarcity + proximity) / 3
```

Spark `rank()` orders scores from highest to lowest, retaining ties.

| Service | Highest-ranked ZIP | Score |
|---|---|---:|
| Veterinary | 10473 | 84.95 |
| Pet store | 10465 | 85.90 |
| Grooming | 10463 | 90.86 |

Grooming has the largest mapped availability gap and greatest mean nearest-service distance. ZIPs 10473, 10465 and 10467 appear in the top ten across all three rankings. Every area in each top ten has no mapped local service of that type.

### K-means clustering

We use six standardized features: active licensing records, median household income, total services per 1,000 licenses and the three nearest-service distances. Models use a fixed random seed of 42 and are evaluated using silhouette scores with squared Euclidean distance.

| k | Silhouette score |
|---:|---:|
| 2 | 0.4978 |
| 3 | 0.4661 |
| 4 | 0.3311 |
| 5 | 0.3562 |

The two-cluster model achieved the highest score among the tested configurations.

| Cluster characteristic | Cluster 0 | Cluster 1 |
|---|---:|---:|
| Areas | 104 | 72 |
| Mean active licensing records | 478.24 | 191.46 |
| Mean median household income | $114,073.47 | $71,239.40 |
| Mean services per 1,000 licenses | 9.05 | 1.35 |
| Mean nearest vet (km) | 0.68 | 2.51 |
| Mean nearest pet store (km) | 0.77 | 2.52 |
| Mean nearest groomer (km) | 1.18 | 3.75 |

Cluster 0 has higher licensing counts and better mapped service access. Cluster 1 has lower mapped availability and longer nearest-service distances. These are descriptive groups, not predictions or evidence of causation.

### Spark performance benchmarking

We benchmarked a ZIP-level aggregation (record count, distinct breeds and average birth year) followed by sorting and collecting the small result. Each configuration uses 16 input partitions, cached input, one warm-up and three timed runs.

| Approximate input size | 1 thread | 4 threads | Speedup |
|---|---:|---:|---:|
| 100,000 | 1.3260 s | 0.6482 s | 2.05× |
| 400,000 | 1.3922 s | 0.6648 s | 2.09× |
| 777,627 | 1.6227 s | 0.7044 s | 2.30× |

Four threads reduced full-dataset execution time by approximately 56.6%. The smaller samples differed slightly between sessions (100,245 vs. 99,943 and 400,782 vs. 400,489 records), so those comparisons are approximate. These measurements demonstrate local parallel processing performance, not end-to-end or multi-machine scalability.

## Output Files

| Path | Contents |
|---|---|
| `reports/profile_report.json` | Consolidated profiling results |
| `reports/benchmark_results.csv` | Six benchmark configurations and individual timings |
| `data/processed/` | Five cleaned Parquet datasets |
| `data/final/nyc_zip_integrated/` | 221 × 22 integrated Parquet |
| `data/final/osm_services_assigned/` | 509 × 13 spatial service records |
| `data/final/service_proximity/` | 221 × 10 proximity dataset |
| `data/final/dog_runs_assigned/` | 95 × 4 dog runs with reported or recovered ZIPs |
| `data/final/nyc_service_metrics/` | 221 × 52 analytical metrics |
| `data/final/nyc_service_rankings/` | 176 × 65 ranked areas |
| `data/final/nyc_clustered_areas/` | 176 × 66 clustered areas |
| `tableau/nyc_zip_preliminary.csv` | 221 × 22 preliminary integration |
| `tableau/nyc_service_metrics.csv` | 221 × 52 service metrics |
| `tableau/nyc_service_rankings.csv` | 221 × 65 comprehensive rankings |
| `tableau/nyc_clustered_areas.csv` | 221 × 66 comprehensive final dataset |
| `tableau/cluster_summary.csv` | 2 × 8 cluster summary |

## Data Dictionary

The final comprehensive dataset extends the integrated data with proximity, availability, eligibility, rankings and cluster assignments. Related fields are grouped below.

| Field or field family | Description |
|---|---|
| `zipcode` | Five-digit ZCTA identifier, stored as a string |
| `land_area`, `water_area` | Geographic area measurements from the source |
| `latitude`, `longitude` | Geographic center coordinates |
| `internal_latitude`, `internal_longitude` | Internal point used for proximity searches |
| `active_license_records` | Active licenses on December 31, 2025, keeping one license per dog |
| `dog_facility_count` | Active dog recreation facilities, including those with ZIPs recovered by location |
| `population`, `households`, `median_household_income` | ACS demographic estimates |
| `animal_complaint_count` | Total matched animal-related 311 complaints, 2021–2025 |
| `animal_welfare_complaints`, `dog_community_complaints`, `facility_complaints`, `animal_sanitation_complaints`, `general_animal_complaints` | Complaint category counts |
| `licenses_per_1000_residents` | Licensing records per 1,000 residents |
| `facilities_per_1000_licenses` | Dog facilities per 1,000 active licensing records |
| `complaints_per_1000_residents`, `complaints_per_1000_licenses` | Normalized complaint rates |
| Service count fields | Mapped veterinary, pet store, grooming and combined service counts |
| `nearest_<service>_km`, `nearest_<service>_name`, `nearest_<service>_id` | Nearest mapped service distance, name and identifier |
| `<service>_per_1000_licenses`, `<service>_per_10000_residents` | Normalized service availability |
| `<service>_availability_gap` | 1 when licensing records are positive and no local service is mapped |
| `within_study_scope`, `residential_area`, `sufficient_license_records` | Eligibility criteria |
| `ranking_eligible`, `eligibility_status` | Eligibility flag and reason |
| `demand_percentile` | Relative licensing demand |
| Service-specific scarcity and proximity percentiles | Relative availability and accessibility disadvantage |
| Service-specific opportunity scores and ranks | Combined relative opportunity indicators |
| `cluster` | K-means cluster assignment (0 or 1) |

Service field families refer to veterinary, pet_store and grooming; combined availability metrics also use total_pet_service. Rates with nonpositive denominators remain null. Excluded areas have blank ranking and cluster values in the comprehensive CSV.

## Working with Tableau

Use `tableau/nyc_clustered_areas.csv` as the primary visualization dataset. It already contains the integrated demographics, licensing, complaints, service metrics, rankings and cluster assignments. No backend setup is needed to use the committed exports.

1. Connect to the CSV using Tableau's Text File option.
2. Treat `zipcode` as a string and geographic identifier, not a numerical measure.
3. Use the provided latitude and longitude for geographic point maps.
4. Filter `ranking_eligible = 1` for ranking and cluster comparisons.
5. Keep missing estimates and excluded rankings distinct from zero values.

Suggested visualizations include licensing demand maps, service availability gaps, top-ranked areas by service type, cluster comparisons and the benchmark timing comparison.

To refresh the primary CSV after rerunning the pipeline in PowerShell:

```powershell
$csv = Get-ChildItem data/final/nyc_clustered_areas_csv -Filter "part-*.csv"
Copy-Item $csv.FullName tableau/nyc_clustered_areas.csv -Force
(Import-Csv tableau/nyc_clustered_areas.csv).Count
```

The original export contains 221 rows. Spark writes CSV and Parquet outputs as directories containing part files; small CSV exports are coalesced to one partition.

## Big Data Course Connections

- **Batch acquisition:** Ordered API pagination and streaming OSM extraction avoid loading entire source datasets into memory.
- **Spark partitions and lazy evaluation:** DataFrames distribute work across partitions; actions trigger execution.
- **Aggregation, joins and shuffling:** ZIP-level summaries combine independent sources using groupBy, SQL and geographic keys.
- **Columnar storage:** Parquet preserves types and supports efficient reads.
- **Geospatial indexing:** MongoDB 2dsphere indexes support spatial assignment and nearest-neighbor queries.
- **Window functions:** Global ranking windows compare eligible areas; this small final workload uses a single partition.
- **Machine learning:** MLlib standardization, K-means and silhouette evaluation identify descriptive area groups.
- **Performance evaluation:** Caching, fixed input partition counts and different local thread counts demonstrate parallel processing tradeoffs.

## Known Limitations

- Licensing records are an imperfect proxy for demand and cannot be verified as unique dogs.
- ZCTAs approximate postal ZIPs; the supplied geographic study frame is not exhaustively validated against municipal boundaries.
- ACS estimates cover multiple years, and the 2026 OSM snapshot does not align exactly with the December 31, 2025 demand reference.
- Licenses renewed after the data was extracted may be missing, so active licenses on December 31, 2025 (65,617) are fewer than on December 31, 2024 (73,847).
- Removing overlapping renewals assumes that two active licenses with the same name, sex, birth year, breed and ZIP belong to one dog.
- OSM coverage is incomplete, omits relations in our extraction and does not fully cover neighboring states. Mapped records are not verified unique businesses or measures of capacity.
- Proximity uses straight-line distances from ZCTA internal points, not travel times or population-weighted access.
- 311 complaints reflect reporting behavior and are not direct measures of commercial demand. Only selected animal-related categories from 2021–2025 were acquired.
- Equal ranking weights and the 50-record eligibility threshold are heuristics. Areas with no mapped local service share the maximum scarcity value, so the ranking does not distinguish between them on scarcity.
- Clustering describes similarities in selected features and does not establish causation.
- Benchmarking uses cached data and local threads, not a multi-machine deployment. Live downloads and hardware differences can change results.

## Project Status

- [x] Data acquisition, profiling and cleaning
- [x] ZIP-level aggregation and integration
- [x] MongoDB spatial assignment and proximity
- [x] Service availability metrics and rankings
- [x] MLlib clustering and evaluation
- [x] Spark performance benchmarking
- [x] Shared analytical CSV exports
- [x] Final repository and reproducibility verification
- [ ] Tableau visualizations
- [ ] Professional business report
- [ ] Final presentation and submission checks
