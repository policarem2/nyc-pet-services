# NYC Pet Services Demand Analysis

## Project Overview

This project uses big data processing and analysis to identify areas of New York City with high demand for pet services and limited access to existing providers.

By combining dog licensing records, 311 service requests, existing pet service locations, dog runs, and demographic information, we aim to identify underserved ZIP codes and potential locations for veterinary clinics, pet grooming businesses, and pet stores.

## Project Objectives

- Collect and process large datasets from multiple external sources.
- Clean and standardize data across different formats and sources.
- Aggregate pet-related demand and service availability by ZIP code.
- Identify areas with high demand and limited access to pet services.
- Explore geographic patterns and clustering using machine learning.
- Evaluate processing performance across different data sizes and Spark configurations.
- Present findings through interactive visualizations.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data acquisition and pipeline development |
| Apache Spark / PySpark | Large-scale data processing and parallel computation |
| Spark SQL | Data aggregation, filtering, and joins |
| Spark MLlib | Planned clustering and machine learning analysis |
| MongoDB | Planned geospatial storage and proximity analysis |
| Tableau | Data visualization and presentation |
| Git / GitHub | Version control and team collaboration |

## Data Sources

| Dataset | Source | Acquisition Status |
|---|---|---|
| Dog Licensing | NYC Open Data | Complete |
| Dog Runs | NYC Open Data | Complete |
| Demographic Data | U.S. Census Bureau ACS | Complete |
| 311 Service Requests | NYC Open Data | In Progress |
| Pet Service Locations | OpenStreetMap | In Progress |

### Data Acquisition

Raw data is collected through external APIs rather than stored directly in the GitHub repository.

Large datasets are downloaded in batches to make acquisition and storage more manageable. These files are then loaded into Spark DataFrames for distributed-capable processing.

The initial acquisition stage has successfully collected:

- Dog licensing: 819,323 records
- Dog runs: 95 records
- Census demographics: 33,772 records

The 311 and OpenStreetMap datasets are still being acquired due to external API connection and timeout issues.

## Project Structure

- `src/00_download_external.py` — Downloads and stores raw data from external sources.
- `src/ingest_profile.py` — Initializes Spark and will handle dataset ingestion and profiling.
- `data/raw/` — Local storage for downloaded datasets.
- `data/processed/` — Planned storage for cleaned and processed datasets.
- `reports/` — Generated data profiling and analysis reports.
- `requirements.txt` — Python dependencies.
- `README.md` — Project documentation.

Raw datasets and local virtual environments are excluded from version control.

## Pipeline

### Stage 1: External Data Acquisition

Retrieve data from NYC Open Data, the U.S. Census Bureau, and OpenStreetMap. Store raw data locally in JSON or CSV format.

### Stage 2: Data Ingestion and Profiling

Load raw datasets into Spark DataFrames. Examine schemas, record counts, missing values, duplicate records, and data partitions.

### Stage 3: Data Cleaning

Standardize column names, data types, ZIP codes, and geographic information. Handle missing values and duplicate records.

### Stage 4: Data Aggregation and Integration

Use Spark SQL and DataFrame operations to aggregate and join datasets at the ZIP code level.

### Stage 5: Analysis and Machine Learning

Develop indicators of pet service demand and availability. Explore geographic proximity, underserved areas, and clustering using Spark MLlib.

### Stage 6: Performance Evaluation and Visualization

Evaluate processing performance using different dataset sizes and local Spark parallelism configurations. Export processed results for visualization in Tableau.

## Environment Setup

### Requirements

- Python
- Java 17
- Git
- Python dependencies listed in `requirements.txt`

### Installation (Windows PowerShell)

Clone the repository:

```powershell
git clone https://github.com/policarem2/nyc-pet-services.git
cd nyc-pet-services
```

Create and activate a virtual environment:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
python -m pip install -r requirements.txt
```

### Census API Configuration

The Census API key is stored as an environment variable rather than included in the source code.

```powershell
$env:CENSUS_API_KEY = "YOUR_API_KEY"
```

API keys can be requested at https://api.census.gov/data/key_signup.html.

## Running the Pipeline

The acquisition script contains individual functions for downloading each dataset.

```powershell
python src/00_download_external.py
```

During development, the main function is configured to test individual datasets rather than execute the entire acquisition pipeline.

Initialize Spark:

```powershell
python src/ingest_profile.py
```

Spark currently runs in local mode for development and testing. Python interpreter configuration is still being finalized.

## Development Progress

- [x] External data acquisition script
- [x] Dog licensing data acquisition
- [x] Dog runs data acquisition
- [x] Census data acquisition
- [x] SparkSession initialization
- [ ] Complete 311 data acquisition
- [ ] Complete OpenStreetMap data acquisition
- [ ] Data ingestion and profiling
- [ ] Data cleaning and standardization
- [ ] ZIP-level aggregation and integration
- [ ] Demand and availability analysis
- [ ] Machine learning and clustering
- [ ] Performance benchmarking
- [ ] Tableau visualizations
