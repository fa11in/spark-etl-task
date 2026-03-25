# Spark ETL Job: Restaurant + Weather Data Enrichment

## Overview

This PySpark ETL pipeline reads restaurant and weather datasets, fixes missing coordinates via the OpenCage Geocoding API, generates 4-character geohashes, and left-joins both datasets into enriched parquet output.

## Project Structure

```
spark-etl-task/
├── src/
│   └── etl_job.py          # Main ETL pipeline
├── tests/
│   └── test_etl_job.py     # Unit tests (19 tests)
├── screenshots/             # Pipeline execution screenshots
├── output/
│   └── enriched_data/       # Output parquet (partitioned by geohash)
└── README.md
```

## Prerequisites

- Python 3.9+
- Java 11
- PySpark 3.5.x
- pygeohash
- requests
- pytest (for tests)

### Install dependencies

```bash
pip install pyspark==3.5.4 pygeohash requests pytest
```

## Dataset

### Restaurant Data (CSV)
- **Path**: `~/Downloads/restaurant_csv/`
- **Columns**: `id, franchise_id, franchise_name, restaurant_franchise_id, country, city, lat, lng`
- **Rows**: 1,997
- **Null coordinates**: 1 row (Dillon, US)

### Weather Data (Parquet, partitioned)
- **Path**: `~/Downloads/weather/`
- **Partitioning**: `year=YYYY/month=MM/day=DD`
- **Columns**: `lat, lng, avg_tmpr_f, avg_tmpr_c, wthr_date`
- **Rows**: 4,817,180

---

## ETL Pipeline Steps

### Step 1: Read Restaurant Data
Read CSV files with schema inference. Cast `lat`/`lng` to `DoubleType` so empty strings become proper nulls.

### Step 2: Fix Null Coordinates
- Filter rows where `lat` or `lng` is null
- Collect null rows to the driver
- Call OpenCage Geocoding API for each null row using `city` and `country`
- Union the fixed rows back into the DataFrame
- **Result**: Dillon, US → (39.6303, -106.0433)

![Null Coordinates Fix](screenshots/05_null_fix.png)

### Step 3: Generate Geohash
- Add a `geohash` column using `pygeohash.encode(lat, lng, precision=4)`
- Precision = 4 characters (approx. 39km × 19.5km grid cells)
- Implemented as a PySpark UDF

### Step 4: Read Weather Data
Read partitioned parquet from `weather/year=YYYY/month=MM/day=DD/`.

### Step 5: Left-Join on Geohash
- Generate 4-char geohash for weather data
- **Deduplicate** weather by `(geohash, wthr_date)` to avoid data multiplication
- Left-join restaurant (with geohash) to weather (deduplicated) on `geohash`
- Rename weather `lat`/`lng` to `weather_lat`/`weather_lng` to avoid collision

### Step 6: Save as Parquet
- Write enriched data partitioned by `geohash`
- Mode = `overwrite` for idempotency

### Full Pipeline Execution

![ETL Pipeline Run](screenshots/02_etl_pipeline_run.png)

---

## Output

- **Path**: `output/enriched_data/`
- **Format**: Parquet, partitioned by `geohash`
- **Enriched rows**: 7,619
- **Geohash partitions**: 693

### Output Schema

```
root
 |-- id: long
 |-- franchise_id: integer
 |-- franchise_name: string
 |-- restaurant_franchise_id: integer
 |-- country: string
 |-- city: string
 |-- lat: double
 |-- lng: double
 |-- weather_lat: double
 |-- weather_lng: double
 |-- avg_tmpr_f: double
 |-- avg_tmpr_c: double
 |-- wthr_date: string
 |-- year: integer
 |-- month: integer
 |-- day: integer
 |-- geohash: string
```

### Output Verification

![Output Verification](screenshots/03_output_verification.png)

### Parquet Partitions

![Parquet Partitions](screenshots/04_parquet_partitions.png)

---

## Running the Job

```bash
cd spark-etl-task

# With default paths
python3 src/etl_job.py

# With custom paths and API key
python3 src/etl_job.py <restaurant_path> <weather_path> <output_path> <opencage_api_key>
```

## Running Tests

```bash
cd spark-etl-task
python3 -m pytest tests/test_etl_job.py -v
```

### Test Results — 19/19 Passed

![Test Results](screenshots/01_test_results.png)

### Test Coverage (19 tests)

| Test Class | Tests | Description |
|---|---|---|
| TestGeohash | 6 | Geohash generation: valid coords, nulls, precision |
| TestGeocoding | 5 | OpenCage API: success, no results, errors (mocked) |
| TestAddGeohashColumn | 2 | Spark UDF: adds geohash column, handles nulls |
| TestFixNullCoordinates | 2 | Fixes null rows, no-op when no nulls |
| TestJoinRestaurantWeather | 2 | Left-join with match and without match |
| TestSaveToParquet | 1 | Save and read-back verification |
| TestIdempotency | 1 | Double-write produces same result |

---

## Key Design Decisions

1. **Idempotency**: Using `mode("overwrite")` ensures re-running produces the same result
2. **No data multiplication**: Weather data is deduplicated by `(geohash, wthr_date)` before joining
3. **Geocoding on driver**: Null rows are collected to driver for API calls (only 1 row), avoiding serialization issues with HTTP clients on workers
4. **Fallback coordinates**: Built-in fallback for known cities when API key is not configured
