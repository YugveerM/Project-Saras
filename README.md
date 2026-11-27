# Real-Time Geospatial Earthquake & Weather Alerts Pipeline
### Final Project — Medallion Lakehouse Architecture (Track A)

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.4%2B-orange.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-2.4%2B-blue.svg)](https://delta.io/)
[![Databricks](https://img.shields.io/badge/Platform-Databricks-red.svg)](https://databricks.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## 1. Project Overview & Selected Track

This project implements an end-to-end cloud data engineering pipeline for **Track A: Earthquake & Weather Alerts (Geospatial Data)**. It continuously captures real-time global seismic hazard feeds and dynamically pairs each epicenter with simultaneous hyper-local meteorological data.

### Data Sources
1. **[USGS Earthquake Hazards Program API](https://earthquake.usgs.gov/earthquakes/feed/v1.0/)**: Live global GeoJSON feeds capturing seismic magnitude, hypocenter depth, alert levels, and tsunami warnings.
2. **[Open-Meteo Weather Forecast API](https://open-meteo.com/en/docs)**: High-resolution surface weather metrics (temperature, humidity, precipitation, wind speed, pressure, WMO weather codes) queried dynamically for each earthquake coordinate.

---

## 2. End-to-End System Architecture

```mermaid
flowchart TD
    subgraph Data_Sources["Live External APIs"]
        USGS["USGS Earthquake API<br/>(GeoJSON Feed)"]
        METEO["Open-Meteo Weather API<br/>(Atmospheric Forecast)"]
    end

    subgraph Week4_Ingestion["Week 4: API Ingestion & Normalized Relational Layer"]
        INGEST["src/ingest.py<br/><i>Exponential Backoff & Rate Limit Handling</i>"]
        LANDING["landing_zone/<br/><i>sample_earthquake_weather_raw.json</i>"]
        LOAD_3NF["src/load_normalized.py<br/><i>Idempotent UPSERT & Hash Keys</i>"]
        DB_3NF[("3NF Relational DB<br/><i>locations, earthquakes,<br/>weather_observations, sources</i>")]
    end

    subgraph Week5_Medallion["Week 5: Star Schema & Databricks Medallion Architecture"]
        TRANSFORM["src/transform_star.py<br/><i>Dimensional Modeling & Energy Metrics</i>"]
        STAR_DB[("Star Schema OLAP<br/><i>fact_earthquake_weather_events<br/>6 Conformed Dimensions</i>")]
        
        DBX["Databricks / PySpark & Delta Lake<br/>(src/databricks_medallion_pipeline.py)"]
        BRONZE["Bronze Delta Lake<br/><i>Append-only Raw Payloads</i>"]
        SILVER["Silver Delta Lake<br/><i>Cleaned, Deduplicated, Typed</i>"]
        GOLD["Gold Delta Lake<br/><i>Star Schema Facts & Business Aggregates</i>"]
    end

    subgraph Reporting["Reporting & Analytics"]
        DASH["Analytical SQL Views & Dashboards<br/><i>Regional Risk, Severe Alert Cross-Sections</i>"]
    end

    USGS --> INGEST
    METEO --> INGEST
    INGEST --> LANDING
    LANDING --> LOAD_3NF
    LOAD_3NF --> DB_3NF
    DB_3NF --> TRANSFORM
    TRANSFORM --> STAR_DB
    STAR_DB --> DASH

    LANDING -.-> DBX
    DBX --> BRONZE --> SILVER --> GOLD --> DASH
```

---

## 3. Repository Structure

```
├── src/
│   ├── ingest.py                         # API ingestion with backoff & rate limit pacing
│   ├── load_normalized.py                # 3NF relational database loader & UPSERT handler
│   ├── transform_star.py                 # Star schema ETL & analytical view generator
│   └── databricks_medallion_pipeline.py  # Production PySpark & Delta Lake Medallion pipeline
├── docs/
│   ├── er_diagram_3nf.md                 # 3NF Normalized schema entity-relationship diagram
│   ├── star_schema_diagram.md            # Star Schema Fact & Dimension model diagram
│   ├── deduplication_strategy.md         # Event evolution & deduplication architecture
│   ├── databricks_guide.md               # Databricks deployment & Delta Lake execution guide
│   └── video_presentation_script.md     # 5-minute video demonstration script & guide
├── sql/
│   ├── create_tables.sql                 # DDL for 3NF normalized tables & indexes
│   └── create_star_schema.sql            # DDL for Star Schema facts, dimensions & views
├── landing_zone/
│   └── sample_earthquake_weather_raw.json # Real ingested sample JSON payload
├── tests/
│   └── test_pipeline.py                  # Automated unit and integration test suite
├── requirements.txt                      # Project Python dependencies
└── README.md                             # Comprehensive project documentation
```

---

## 4. Key Milestones & Deliverables

### Week 4: Ingestion & Relational Normalization (3NF)
- **Resilient API Ingestion (`src/ingest.py`)**: Built with custom `ResilientSession` providing exponential backoff with jitter, retry limits, and HTTP 429 rate limit pacing.
- **Landing Zone Snapshot**: Raw payloads stored in `landing_zone/sample_earthquake_weather_raw.json`.
- **Normalized 3NF Schema (`docs/er_diagram_3nf.md`, `sql/create_tables.sql`)**: Decoupled into `earthquake_sources`, `locations`, `earthquakes`, `weather_observations`, and `wmo_weather_codes`.
- **Deduplication Strategy (`docs/deduplication_strategy.md`)**: Documented event evolution logic using SQL `ON CONFLICT DO UPDATE WHERE updated > existing` and PySpark window ranking.
- **Relational Loader (`src/load_normalized.py`)**: Parses raw JSON and populates 3NF tables with transaction safety.

### Week 5: Star Schema & Databricks Medallion Architecture
- **Star Schema Design (`docs/star_schema_diagram.md`, `sql/create_star_schema.sql`)**:
  - **Fact**: `fact_earthquake_weather_events` (measures: magnitude, depth, significance, energy in Joules, weather metrics).
  - **Dimensions**: `dim_date`, `dim_time`, `dim_location` (with climate bands & elevation tiers), `dim_source`, `dim_weather_condition`, and `dim_alert_severity`.
- **Dimensional Transformation (`src/transform_star.py`)**: Generates surrogate keys, Gutenberg-Richter seismic energy ($E = 10^{4.8 + 1.5 \times M}$), and creates analytical views.
- **Databricks Cloud Pipeline (`src/databricks_medallion_pipeline.py`)**:
  - **Bronze**: Append-only Delta table preserving raw JSON strings with lineage metadata.
  - **Silver**: Exploded, typed, coordinate-validated, and deduplicated Delta tables partitioned by `event_date`.
  - **Gold**: Conformed Star Schema dimensional Delta tables with Z-ORDER optimization and pre-computed risk aggregates.

---

## 5. Quickstart & Local Execution

### 1. Installation
Clone the repository and install required packages:
```bash
git clone <repo_url>
cd Project_saras
pip install -r requirements.txt
```

### 2. Fetch Live Ingestion Data (Week 4)
Fetch live seismic data from USGS and enrich with Open-Meteo weather:
```bash
python3 src/ingest.py --feed all_day --limit 20
```

### 3. Load into Normalized 3NF Database (Week 4)
Initialize tables and load records:
```bash
python3 src/load_normalized.py
```

### 4. Transform into Star Schema & View Analytics (Week 5)
Transform normalized data into Star Schema facts and dimensions:
```bash
python3 src/transform_star.py
```

### 5. Launch Interactive Analytical Dashboard
Generate and launch the interactive visual reporting dashboard:
```bash
# Generate the standalone HTML report:
python3 src/dashboard.py

# Open directly in browser:
open docs/dashboard.html

# Or launch local dashboard server on http://localhost:8050:
python3 src/dashboard.py --serve
```

### 6. Run Automated Tests
Execute the full test suite verifying all pipeline components:
```bash
python3 -m unittest discover -s tests -v
```

---

## 6. Analytical Dashboard Queries

The Gold layer provides instant analytical views:

```sql
-- Regional Seismic Activity and Simultaneous Weather Overview
SELECT
    l.country_or_state AS region,
    COUNT(f.event_fact_id) AS total_events,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude,
    ROUND(MAX(f.magnitude), 2) AS max_magnitude,
    ROUND(AVG(f.temperature_2m_c), 1) AS avg_temperature_c,
    ROUND(AVG(f.wind_speed_10m_kmh), 1) AS avg_wind_speed_kmh,
    SUM(f.tsunami_flag) AS total_tsunami_alerts
FROM fact_earthquake_weather_events f
JOIN dim_location l ON f.location_key = l.location_key
GROUP BY l.country_or_state
ORDER BY total_events DESC;
```

---

## 7. Video Presentation Guide

A comprehensive, timed script for the 5-minute video demonstration is located at:
[`docs/video_presentation_script.md`](file:///Users/arnavgupta/Desktop/Project_saras/docs/video_presentation_script.md).

It walks through all four required rubrics:
1. Live API ingestion script execution
2. Normalized 3NF and Star Schema tables populated with clean data
3. Databricks Medallion cloud architecture (Bronze / Silver / Gold Delta Lake)
4. Final analytical reporting layer and insights
