# NYC Pet Services Demand Analysis

## Project Overview

This project explores the relationship between pet ownership demand, demographic characteristics, and pet service availability across New York City.

Our goal is to identify geographic areas that may benefit from additional pet-related services, including veterinary clinics, groomers, pet stores, and dog recreation facilities.

We are using distributed data processing to collect, clean, integrate, and analyze multiple public datasets, ultimately producing geographic demand indicators and interactive visualizations.

## Project Objectives

- Analyze dog licensing records as an indicator of pet ownership demand.
- Examine the distribution of pet services and recreational facilities.
- Incorporate population, household, and income estimates.
- Identify potential gaps between demand and service availability.
- Evaluate geographic proximity to pet services.
- Identify neighborhood patterns using clustering.
- Evaluate Spark performance across different processing configurations.
- Present our findings through Tableau visualizations.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data acquisition and pipeline development |
| PySpark | Distributed data processing |
| Spark SQL | Data transformations, aggregation, and joins |
| Spark MLlib | K-means clustering (planned) |
| Parquet | Efficient intermediate data storage |
| MongoDB | Geospatial analysis (planned) |
| Tableau | Interactive visualizations |
| Git/GitHub | Version control and collaboration |

## Data Sources

| Dataset | Source | Status |
|---|---|---|
| NYC Dog Licensing | NYC Open Data | Downloaded and processed |
| NYC Dog Runs | NYC Open Data | Downloaded and processed |
| ACS 2024 Five-Year Estimates | U.S. Census Bureau | Downloaded and processed |
| NYC ZIP Code Tabulation Areas | NYC Open Data | Downloaded and integrated |
| NYC 311 Service Requests | NYC Open Data | In progress |
| Pet Service Locations | OpenStreetMap | In progress |

### Dataset Links

- [NYC Dog Licensing Dataset](https://data.cityofnewyork.us/d/nu7n-tubp)
- [NYC Dog Runs](https://data.cityofnewyork.us/d/hxx3-bwgv)
- [NYC ZIP Code Tabulation Areas](https://data.cityofnewyork.us/d/35j5-n34v)
- [NYC 311 Service Requests — 2010–2019](https://data.cityofnewyork.us/d/76ig-c548)
- [NYC 311 Service Requests — 2020–Present](https://data.cityofnewyork.us/d/erm2-nwe9)
- [U.S. Census Bureau API](https://www.census.gov/data/developers.html)
- [OpenStreetMap](https://www.openstreetmap.org/)

## Repository Structure

```
nyc-pet-services/
│
├── src/
│   ├── 00_download_external.py
│   ├── ingest_profile.py
│   ├── 02_clean_data.py
│   ├── explore_licensing.py
│   ├── explore_active_licenses.py
│   └── 03_aggregate_join.py
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── final/
│
├── reports/
│   └── profile_report.json
│
├── docs/
├── notebooks/
├── tableau/
├── requirements.txt
├── .gitignore
└── README.md
```

The data directories are generated locally by the pipeline and are not committed to GitHub. This prevents large raw datasets and generated output files from unnecessarily increasing the repository size.

## Environment Setup

### 1. Clone the repository

```bash
git clone https://github.com/policarem2/nyc-pet-services.git
cd nyc-pet-services
```

If the repository has already been cloned:

```bash
git switch main
git pull origin main
```

### 2. Create a virtual environment

Python 3.12 and Java 17 were used during initial development.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

macOS/Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### 4. Verify Python and Java

```bash
python --version
java -version
```

PySpark requires a compatible Java installation.

### Windows Spark Configuration

During development, we encountered an issue where Spark could read datasets but could not successfully write Parquet files because the Hadoop native library was not being loaded.

For Windows environments using native Hadoop binaries, verify that `HADOOP_HOME` points to the Hadoop installation and that its `bin` directory is included in `PATH`.

Example configuration for an installation located at `C:\hadoop`:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
```

The Hadoop binaries must be compatible with the Hadoop version used by Spark.

To explicitly configure Spark to use the project's Python environment:

```powershell
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = (Get-Command python).Source
```

These PowerShell environment settings apply to the current terminal session unless configured permanently.

## Running the Pipeline

All commands should be executed from the repository's root directory with the virtual environment activated.

### Stage 1: Data Acquisition

File: `src/00_download_external.py`

This script contains functions for downloading external datasets.

Large datasets are downloaded in batches to avoid loading the entire API response into memory. The resulting files can then be processed using Spark.

The acquisition script is still being developed, so individual download functions can currently be executed independently.

#### Download dog licensing records

```bash
python -c "import runpy; m = runpy.run_path('src/00_download_external.py'); m['download_dataset'](url=m['BASE_URL'] + '/nu7n-tubp.json', dataset_name='dog_licensing', order_by=':id')"
```

#### Download dog recreation facilities

```bash
python -c "import runpy; m = runpy.run_path('src/00_download_external.py'); m['download_dataset'](url=m['BASE_URL'] + '/hxx3-bwgv.json', dataset_name='dog_runs', order_by='objectid')"
```

#### Download Census demographic data

A Census API key is required for our current download function.

Windows PowerShell:

```powershell
$env:CENSUS_API_KEY = "YOUR_API_KEY"
```

macOS/Linux:

```bash
export CENSUS_API_KEY="YOUR_API_KEY"
```

Run the download function:

```bash
python -c "import runpy; m = runpy.run_path('src/00_download_external.py'); m['download_census_data'](2024)"
```

API keys should never be committed to the repository.

#### Download NYC geographic boundaries

```bash
python -c "import runpy; m = runpy.run_path('src/00_download_external.py'); m['download_nyc_zctas']()"
```

Existing nonempty download directories are protected against accidental overwrites. Datasets that have already been downloaded do not need to be downloaded again.

### Stage 2: Data Ingestion and Profiling

File: `src/ingest_profile.py`

```bash
python src/ingest_profile.py
```

This stage loads the raw datasets into Spark DataFrames and examines:

- Record counts
- Column counts
- Data types and schemas
- Spark partitions
- Missing values
- Exact duplicate records
- Sample records

Profiling results are saved to:

```
reports/profile_report.json
```

### Initial Profiling Results

| Dataset | Raw records | Exact duplicate records |
|---|---:|---:|
| Dog licensing | 819,323 | 41,300 |
| Dog recreation facilities | 95 | 0 |
| Census demographics | 33,772 | 0 |
| Total | 853,190 | 41,300 |

The NYC geographic reference was acquired after this initial profiling stage and contains an additional 221 records.

### Stage 3: Data Cleaning

File: `src/02_clean_data.py`

```bash
python src/02_clean_data.py
```

This stage prepares the datasets for analysis by:

- Removing exact duplicate records.
- Standardizing ZIP codes.
- Renaming columns for readability.
- Converting dates and numerical values to appropriate data types.
- Handling invalid or missing values.
- Filtering dog recreation facilities by active status.
- Preserving geographic information for later spatial analysis.

Cleaned datasets are stored in Parquet format to preserve their schemas and allow efficient Spark processing.

### Cleaning Results

| Dataset | Raw records | Cleaned records |
|---|---:|---:|
| Dog licensing | 819,323 | 777,627 |
| Dog recreation facilities | 95 | 95 |
| Census demographics | 33,772 | 33,772 |
| Total | 853,190 | 811,494 |

An additional 396 licensing records were removed after duplicate removal because their ZIP codes were missing or invalid.

There are also 14 active dog recreation facilities without valid ZIP codes. These records have been preserved for potential geographic recovery later in the project.

### Stage 4: Exploratory Licensing Analysis

Before aggregating the licensing dataset, we examined its historical coverage and investigated potential repetitions across extraction years.

```bash
python src/explore_licensing.py
```

This script examines:

- Licensing issue and expiration date ranges.
- Records by issue year.
- Records by extraction year.
- Distinct ZIP codes.
- Missing licensing dates.
- ZIP codes with the highest historical licensing counts.

The licensing dataset contains records issued between September 2014 and December 2025.

To inspect active licensing records:

```bash
python src/explore_active_licenses.py
```

We selected December 31, 2024, as our initial reference date to align the licensing analysis more closely with our 2024 Census demographic estimates.

A licensing record is considered active for this analysis when its issue date is on or before the reference date and its expiration date is on or after the reference date.

### Active Licensing Results

| Processing step | Records |
|---|---:|
| Cleaned historical licensing records | 777,627 |
| Records valid on December 31, 2024 | 148,541 |
| Repeated records across extraction years | 74,694 |
| Distinct active licensing records | 73,847 |
| Records within the NYC study area | 73,540 |

Repeated records were identified by comparing licensing fields while excluding the extraction year.

This was an important preprocessing step because approximately half of the initially selected active records were repetitions under this comparison.

The dataset does not provide a unique dog identifier, so these counts are treated as licensing demand indicators rather than exact dog population estimates.

### Stage 5: Aggregation and Integration

File: `src/03_aggregate_join.py`

```bash
python src/03_aggregate_join.py
```

This stage combines our cleaned datasets into one geographic dataset with one row per NYC ZCTA.

The NYC geographic reference serves as the foundation of our analysis.

We use Spark to:

- Filter active licensing records.
- Remove repeated licensing records across extraction years.
- Aggregate licensing records by ZIP code.
- Aggregate dog recreation facilities by ZIP code.
- Prepare Census demographic estimates.
- Join datasets using geographic identifiers.
- Calculate preliminary normalized demand metrics.
- Validate geographic uniqueness and record counts.
- Export the integrated dataset.

Left joins preserve all geographic areas in our NYC reference, including areas without matching licensing or facility records.

Left anti joins are used to identify geographic keys outside our study area.

### Integrated Dataset Results

As of December 2, 2026:

| Metric | Result |
|---|---:|
| NYC ZCTAs | 221 |
| Distinct active licensing records | 73,540 |
| Matched dog recreation facilities | 81 |
| Integrated columns | 14 |
| Missing population estimates | 0 |
| Missing household estimates | 0 |
| Missing income estimates | 30 |
| Zero-population ZCTAs | 27 |

Both Parquet and CSV exports have been successfully generated and verified.

## Integrated Dataset Data Dictionary

| Column | Description |
|---|---|
| `zipcode` | Five-digit geographic identifier |
| `land_area` | Land area from the ZCTA reference |
| `water_area` | Water area from the ZCTA reference |
| `latitude` | Geographic center latitude |
| `longitude` | Geographic center longitude |
| `internal_latitude` | Internal geographic point latitude |
| `internal_longitude` | Internal geographic point longitude |
| `active_license_records` | Distinct licensing records valid on the reference date |
| `dog_facility_count` | Distinct matched dog recreation facilities |
| `population` | ACS population estimate |
| `households` | ACS household estimate |
| `median_household_income` | ACS median household income estimate |
| `licenses_per_1000_residents` | Population-normalized licensing demand |
| `facilities_per_1000_licenses` | Facility availability relative to licensing demand |

## Inspecting the Data

The following commands can be used to inspect individual datasets without modifying them.

### Inspect the saved profiling report

Windows PowerShell:

```powershell
Get-Content reports/profile_report.json
```

macOS/Linux:

```bash
cat reports/profile_report.json
```

### Inspect a cleaned dataset

```bash
python -c "import sys; sys.path.insert(0, 'src'); from ingest_profile import create_spark_session; spark = create_spark_session(); df = spark.read.parquet('data/processed/dog_licensing'); print('Records:', df.count()); df.printSchema(); df.show(10); spark.stop()"
```

The dataset path can be replaced with:

```
data/processed/dog_runs
data/processed/census
```

### Inspect the NYC geographic reference

```bash
python -c "import sys; sys.path.insert(0, 'src'); from ingest_profile import create_spark_session, load_json_dataset; spark = create_spark_session(); df = load_json_dataset(spark, 'nyc_zctas'); print('Records:', df.count()); df.printSchema(); spark.stop()"
```

### Inspect the integrated dataset

```bash
python -c "import sys; sys.path.insert(0, 'src'); from ingest_profile import create_spark_session; spark = create_spark_session(); df = spark.read.parquet('data/final/nyc_zip_integrated'); print('Records:', df.count()); print('Columns:', len(df.columns)); df.printSchema(); df.show(20, truncate=False); spark.stop()"
```

Expected dimensions for the current integrated dataset:

```
Records: 221
Columns: 14
```

### View the ZIP codes with the highest licensing demand

```bash
python -c "import sys; sys.path.insert(0, 'src'); from ingest_profile import create_spark_session; spark = create_spark_session(); df = spark.read.parquet('data/final/nyc_zip_integrated'); df.select('zipcode', 'active_license_records', 'population', 'dog_facility_count').orderBy('active_license_records', ascending=False).show(20); spark.stop()"
```

### View population-normalized licensing demand

```bash
python -c "import sys; sys.path.insert(0, 'src'); from ingest_profile import create_spark_session; spark = create_spark_session(); df = spark.read.parquet('data/final/nyc_zip_integrated'); df.filter('population > 0').select('zipcode', 'active_license_records', 'population', 'licenses_per_1000_residents').orderBy('licenses_per_1000_residents', ascending=False).show(20); spark.stop()"
```

Very small populations may produce unusually high normalized rates. These results should be interpreted carefully.

### Identify areas with licensing demand but no matched dog facilities

```bash
python -c "import sys; sys.path.insert(0, 'src'); from ingest_profile import create_spark_session; spark = create_spark_session(); df = spark.read.parquet('data/final/nyc_zip_integrated'); df.filter('active_license_records > 0 AND dog_facility_count = 0').select('zipcode', 'active_license_records', 'population').orderBy('active_license_records', ascending=False).show(20); spark.stop()"
```

These results indicate potential areas for further investigation, not confirmed service shortages.

## Output Files

| Path | Purpose |
|---|---|
| `reports/profile_report.json` | Initial dataset profiling results |
| `data/processed/dog_licensing/` | Cleaned licensing records |
| `data/processed/dog_runs/` | Cleaned recreation facility records |
| `data/processed/census/` | Cleaned Census demographics |
| `data/final/nyc_zip_integrated/` | Integrated Parquet dataset |
| `data/final/nyc_zip_preliminary_csv/` | Preliminary Tableau CSV export |

Spark writes datasets into directories containing one or more part files. The preliminary CSV export is intentionally reduced to a single partition because the integrated dataset is small.

## Working with Tableau

The preliminary CSV is available after running the aggregation pipeline.

To locate and rename the generated CSV in Windows PowerShell:

```powershell
$csv = Get-ChildItem data/final/nyc_zip_preliminary_csv -Filter "*.csv"

Copy-Item $csv.FullName "data/final/nyc_zip_preliminary.csv"
```

Verify the number of records:

```powershell
(Import-Csv "data/final/nyc_zip_preliminary.csv").Count
```

Expected result:

```
221
```

For visualization development, the CSV can also be shared directly without requiring the entire backend environment or raw datasets.

When importing into Tableau:

1. Connect to the CSV using the Text File option.
2. Ensure `zipcode` is treated as a string or geographic identifier rather than a numerical measure.
3. Assign latitude and longitude to their appropriate geographic roles.
4. Review missing values before creating calculated fields.
5. Treat the current dataset as preliminary.

### Potential Visualizations

- Geographic distribution of active licensing records.
- Licensing demand per 1,000 residents.
- Distribution of dog recreation facilities.
- Comparison of licensing demand and facility availability.
- Relationships between licensing demand, population, households, and income.
- Potential geographic service gaps.
- Interactive ZIP-level demographic comparisons.

Additional visualizations will become possible once the 311 and OpenStreetMap datasets are integrated.

## Big Data Concepts

This project incorporates several concepts from our Big Data coursework:

- **Batch processing:** Downloading large datasets in manageable batches.
- **Distributed processing:** Using Spark DataFrames and partitions to process large datasets.
- **Schema management:** Standardizing data types across independent sources.
- **Data quality:** Identifying missing values, invalid records, and duplicates.
- **Distributed aggregation:** Grouping individual records into geographic summaries.
- **Spark SQL:** Transforming and joining structured datasets.
- **Shuffling:** Redistributing records across partitions during aggregation and joins.
- **Lazy evaluation:** Building transformations before executing Spark actions.
- **Caching:** Reusing computed datasets for validation and export.
- **Columnar storage:** Using Parquet for efficient data storage and retrieval.
- **Partition management:** Reducing the small final dataset to one partition for CSV export.

Clustering, geospatial processing, and scalability benchmarking will be incorporated during later development stages.

## Current Development Progress

### Completed

- [x] Repository and environment setup
- [x] Dog licensing data acquisition
- [x] Dog recreation facility acquisition
- [x] Census demographic acquisition
- [x] Initial ingestion and profiling
- [x] Initial data cleaning
- [x] NYC geographic reference acquisition
- [x] Exploratory licensing analysis
- [x] Cross-extraction duplicate analysis
- [x] Initial ZIP-level aggregation
- [x] Initial dataset integration
- [x] Preliminary normalized demand metrics
- [x] Parquet and CSV exports
- [x] Export verification

### Remaining

- [ ] Complete 311 complaint acquisition
- [ ] Complete OpenStreetMap pet service acquisition
- [ ] Clean and integrate remaining datasets
- [ ] Recover missing geographic assignments where possible
- [ ] Geographic proximity analysis
- [ ] Service-specific demand rankings
- [ ] Spark MLlib K-means clustering
- [ ] Scalability and performance benchmarking
- [ ] Final Tableau datasets
- [ ] Interactive visualizations
- [ ] Final report and presentation

## Known Limitations

- Licensing records are used as a proxy for pet ownership demand and do not necessarily represent unique dogs.
- Identical licensing records across extraction years are treated as repetitions, although unique identifiers are unavailable to confirm this.
- ZIP codes and Census ZCTAs are related but are not identical geographic concepts.
- ACS five-year estimates represent a multiyear estimation period rather than a single-day population snapshot.
- Licensing records and facility data may reflect different collection periods.
- Fourteen dog recreation facilities currently lack valid ZIP codes.
- Zero matched facilities does not necessarily indicate a complete absence of accessible facilities.
- Some geographic areas have missing income estimates or zero population.
- The 311 and OpenStreetMap datasets have not yet been integrated due to API timeout and availability issues.
- Initial processing has been performed locally using Spark. Distributed scalability will be evaluated during the benchmarking stage.


## Academic Context

This project is being developed for our Big Data course at NYU Tandon School of Engineering.

The project demonstrates how distributed data processing and analytical techniques can be applied to a real-world geographic service demand problem.
