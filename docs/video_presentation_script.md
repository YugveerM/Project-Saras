# 5-Minute Final Project Video Presentation Script

**Project Title:** End-to-End Geospatial Earthquake & Weather Alerts Pipeline  
**Track:** Track A — Earthquake & Weather Alerts (USGS & Open-Meteo Integration)  
**Target Duration:** 5 Minutes (300 Seconds)  

---

## Presentation Outline & Timing Breakdown

| Section | Topic | Visual on Screen | Duration |
|---|---|---|---|
| **Part 1** | **Introduction & Track Selection** | Title slide, architecture diagram, APIs overview | 0:00 – 0:45 (45s) |
| **Part 2** | **Live Ingestion & Resilient Landing** | Terminal running `src/ingest.py`, JSON landing zone | 0:45 – 1:45 (60s) |
| **Part 3** | **Normalized (3NF) Relational Schema & Loading** | 3NF ER diagram, running `src/load_normalized.py`, DB queries | 1:45 – 2:45 (60s) |
| **Part 4** | **Star Schema & Dimensional Transformation** | Star schema diagram, running `src/transform_star.py` | 2:45 – 3:45 (60s) |
| **Part 5** | **Databricks Cloud Platform & Medallion Pipeline** | Databricks UI / PySpark Delta Lake notebook (Bronze $\to$ Silver $\to$ Gold) | 3:45 – 4:45 (60s) |
| **Part 6** | **Analytics, Dashboard Insights & Conclusion** | Analytical SQL view output, conclusion slide | 4:45 – 5:00 (15s) |

---

## Detailed Word-for-Word Script

### Part 1: Introduction & Track Selection (0:00 – 0:45)
> **[Speaker on Screen / Screen showing Title Slide & Architecture]**  
> *"Hello everyone! Welcome to my final data engineering project presentation.  
> For this project, I chose **Track A: Earthquake & Weather Alerts**, focusing on live geospatial streaming data.  
> 
> Our pipeline integrates two live data sources:  
> 1. The **USGS Earthquake Hazards API**, providing real-time seismic event locations, magnitude, depth, and tsunami warnings.  
> 2. The **Open-Meteo Weather API**, which we query dynamically using the exact latitude and longitude of each earthquake to capture simultaneous surface temperature, wind speed, pressure, and weather conditions.  
> 
> Our objective is to process this complex nested JSON through a full **Medallion Architecture** using **Databricks, Delta Lake, and PySpark**, transitioning from raw landing to a 3NF normalized model, and finally to an analytical Star Schema for executive reporting."*

---

### Part 2: API Ingestion & Landing Zone Demonstration (0:45 – 1:45)
> **[Switch screen to VS Code / Terminal]**  
> *"Let's start with Week 4's milestone: API Ingestion.  
> In `src/ingest.py`, we designed a production-grade ingestion service with a `ResilientSession` class.  
> Because public APIs enforce rate limits, we implemented **exponential backoff with randomized jitter** and HTTP 429 rate limit detection using `Retry-After` headers.  
> 
> Watch as I execute the ingestion script live in the terminal:*  
> ```bash
> python3 src/ingest.py --limit 15
> ```
> *The script connects to the USGS feed, discovers the active earthquake events, and synchronously enriches each coordinate by calling Open-Meteo with a polite delay.  
> 
> As you can see in the terminal log, all 15 events are successfully enriched and written to our `landing_zone/` folder in raw JSON format, including our canonical sample file `sample_earthquake_weather_raw.json`. Each snapshot captures full audit metadata, including batch IDs and ISO timestamps."*

---

### Part 3: Normalized (3NF) Relational Database & Deduplication (1:45 – 2:45)
> **[Display 3NF ER Diagram on screen]**  
> *"Next is our 3NF Relational Model.  
> In raw GeoJSON, coordinates and network sources are repeated. To eliminate redundancy and ensure data integrity, we normalized the schema into 3NF:  
> - `earthquake_sources` isolates seismic agency networks.  
> - `locations` stores distinct geospatial coordinates using a deterministic MD5 coordinate hash.  
> - `earthquakes` holds core seismic metrics.  
> - `weather_observations` captures correlated atmospheric readings linked to standard `wmo_weather_codes`.  
> 
> A critical feature is our **Deduplication Strategy**. Because USGS frequently updates magnitude, depth, and citizen felt reports over time, our loader `src/load_normalized.py` uses an **idempotent SQL UPSERT**:  
> ```bash
> python3 src/load_normalized.py
> ```
> *Looking at the database verification output, all foreign keys are enforced, and re-running the loader updates existing records only if the new `updated_time` is newer, strictly preventing duplicate records and state drift."*

---

### Part 4: Star Schema Design & Dimensional Transformations (2:45 – 3:45)
> **[Display Star Schema Diagram on screen]**  
> *"Moving to Week 5: Star Schema and Analytical Transformations.  
> To support high-performance OLAP queries and BI reporting, we designed a Star Schema centered around `fact_earthquake_weather_events`.  
> 
> The fact table connects to six dimensions:  
> - `dim_date` and `dim_time` for temporal drill-downs  
> - `dim_location` with climate latitude bands (Polar, Temperate, Tropical) and elevation tiers  
> - `dim_source`, `dim_weather_condition`, and `dim_alert_severity`.  
> 
> In `src/transform_star.py`, we calculate derived analytical metrics, including total **seismic energy in Joules** using the Gutenberg-Richter formula: $E = 10^{4.8 + 1.5 \times M}$.  
> 
> Let's run the transformation script:*  
> ```bash
> python3 src/transform_star.py
> ```
> *The script instantly populates the dimensions and fact table, and prints our analytical summary view directly in the console."*

---

### Part 5: Databricks Cloud Platform Implementation (3:45 – 4:45)
> **[Switch screen to Databricks Workspace / PySpark Pipeline Notebook]**  
> *"Now let's examine the cloud platform implementation on **Databricks**.  
> In `src/databricks_medallion_pipeline.py`, we implemented the complete **Medallion Architecture** using PySpark and Delta Lake:  
> 
> 1. **Bronze Layer**: We ingest the landing zone JSON directly into an append-only Delta table `bronze_earthquake_weather`, adding ingestion lineage and input filenames.  
> 2. **Silver Layer**: We explode the raw records, parse typed schemas, apply data quality checks, and deduplicate with PySpark window functions: `row_number().over(Window.partitionBy('earthquake_id').orderBy(col('updated_time_epoch_ms').desc()))`. The cleaned data is saved as a partitioned Delta table.  
> 3. **Gold Layer**: We generate dimensional Delta tables, compute the fact table with derived energy metrics, and optimize storage with Delta Lake Z-ORDER indexing for sub-second query performance."*

---

### Part 6: Reporting Layer, Key Insights & Conclusion (4:45 – 5:00)
> **[Display Analytical View / Metrics Table]**  
> *"Finally, here are the analytical insights from our Gold Layer views:  
> We can monitor real-time correlation between seismic intensity and localized weather, identify cluster regions like Alaska and California, and isolate high-significance events with active weather advisories.  
> 
> All unit tests pass, and all code, DDL scripts, sample data, and architecture diagrams are committed to our GitHub repository.  
> Thank you for watching!"*

---

## Video Recording Tips & Checklist
- [ ] Record in 1080p at 30/60 fps.
- [ ] Keep terminal font readable (14-16pt).
- [ ] Keep screen switches smooth between Slides $\to$ Terminal $\to$ Databricks UI.
- [ ] Verify audio levels before recording.
