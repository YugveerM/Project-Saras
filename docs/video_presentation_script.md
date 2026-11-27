# 5-Minute Final Project Video Demonstration Script

**Project Title:** End-to-End Geospatial Earthquake & Weather Alerts Lakehouse Pipeline  
**Track:** Track A — Earthquake & Weather Alerts (USGS & Open-Meteo Integration)  
**Total Target Duration:** Exactly 5 Minutes (300 Seconds)  
**Pacing:** ~130–140 words per minute (Natural conversational pace with live screen demonstrations)

---

## Complete Video Timeline & Screen Display Plan

| Timestamp | Duration | Section | On-Screen Display / Action |
|---|---|---|---|
| **0:00 – 0:40** | 40s | **1. Introduction & Track Selection** | Camera on speaker / Display Slide with Project Title, Track A Architecture Diagram |
| **0:40 – 1:35** | 55s | **2. Live Ingestion & Landing Zone** | Terminal in VS Code running `python3 src/ingest.py --limit 15` $\to$ Open `landing_zone/sample_earthquake_weather_raw.json` |
| **1:35 – 2:30** | 55s | **3. 3NF Schema & Deduplication** | Display Mermaid 3NF ER Diagram $\to$ Terminal running `python3 src/load_normalized.py` |
| **2:30 – 3:25** | 55s | **4. Star Schema & Transformation** | Display Star Schema Diagram $\to$ Terminal running `python3 src/transform_star.py` |
| **3:25 – 4:20** | 55s | **5. Databricks Cloud Platform** | Databricks Workspace UI / Notebook showing PySpark Bronze $\to$ Silver $\to$ Gold Medallion Pipeline |
| **4:20 – 5:00** | 40s | **6. Analytical Dashboard & Conclusion** | Web browser showing `docs/dashboard.html` $\to$ Camera on speaker concluding |

---

## Verbatim Video Script with Exact Visual Cues

### Section 1: Introduction & Track Selection [0:00 – 0:40]

**[DISPLAY ON SCREEN: Project Slide showing "Track A: Real-Time Geospatial Earthquake & Weather Pipeline", Architecture Flowchart, and your Name]**

> "Good morning, professor and fellow peers.
> 
> Welcome to my final project demonstration for our cloud data engineering capstone. 
> For this project, I chose **Track A: Earthquake & Weather Alerts**, which focuses on real-time geospatial streaming data.
> 
> Our pipeline integrates two live external data sources:
> First, the **USGS Earthquake API**, providing live global seismic feeds with epicenter coordinates, magnitude, depth, and tsunami alerts.
> Second, the **Open-Meteo Weather API**, which our pipeline queries dynamically using the exact latitude and longitude of each earthquake to retrieve surface temperature, humidity, wind speed, pressure, and weather conditions at the moment the event occurs.
> 
> Today, I will walk you through our complete pipeline: from resilient API ingestion into our landing zone, to a 3NF normalized database, our Star Schema dimensional model, our Databricks Medallion cloud architecture, and finally our live analytical reporting dashboard."

---

### Section 2: Live API Ingestion & Resilient Landing Zone [0:40 – 1:35]

**[DISPLAY ON SCREEN: Switch screen to VS Code / Terminal with a clean prompt in `Project_saras` directory]**

> "Let's begin with Week 4's milestone: API Ingestion.
> 
> In `src/ingest.py`, we engineered a production-grade ingestion client with exponential backoff, randomized jitter, and rate-limit handling to safely interface with public APIs without hitting HTTP 429 limits.
> 
> Watch as I execute the ingestion script live in the terminal:"

**[ACTION: Type and run in Terminal:]**
```bash
python3 src/ingest.py --feed all_day --limit 15
```

**[POINT ON SCREEN: As the logs stream by in the terminal:]**
> "Notice the logger output: our script connects to the USGS `all_day` feed, discovers over 200 active seismic events, and enriches the latest 15 coordinates by polling Open-Meteo with polite pacing delays. All 15 requests succeed with zero errors."

**[ACTION: Switch VS Code tab to `landing_zone/sample_earthquake_weather_raw.json` and scroll through line 1 to 40]**
> "The raw payloads are immediately written to our landing zone. Here is our canonical deliverable, `sample_earthquake_weather_raw.json`. Each record preserves the raw GeoJSON geometry alongside the nested weather payload, complete with batch IDs and UTC audit timestamps."

---

### Section 3: 3NF Relational Model & Deduplication Strategy [1:35 – 2:30]

**[DISPLAY ON SCREEN: Open `docs/er_diagram_3nf.md` showing the Mermaid 3NF Entity-Relationship Diagram]**

> "Next, in Week 4, we designed our Third Normal Form (3NF) relational database.
> As shown in this ER diagram, we decoupled repeating coordinates and reporting agencies into normalized entities:
> - `earthquake_sources` for seismic networks
> - `locations` with deterministic MD5 spatial hashing
> - `earthquakes` for core event measurements
> - and `weather_observations` linked to standard `wmo_weather_codes`.
> 
> A critical engineering challenge here is **event evolution**: USGS frequently updates an earthquake's magnitude, hypocenter depth, and felt reports over several hours. To handle this, our deduplication strategy implements an idempotent SQL UPSERT that only overwrites existing records if the incoming update timestamp is newer."

**[ACTION: Switch to Terminal and run:]**
```bash
python3 src/load_normalized.py
```

**[POINT ON SCREEN: Point to the printed table summary in the terminal:]**
> "As you can see, our loader initializes the schema from `create_tables.sql`, verifies foreign keys, and loads the records without duplication. The joined view at the bottom proves our referential integrity is 100% intact."

---

### Section 4: Star Schema Design & Dimensional Transformations [2:30 – 3:25]

**[DISPLAY ON SCREEN: Open `docs/star_schema_diagram.md` showing the Star Schema Fact and 6 Dimension Tables]**

> "Moving to Week 5, we converted our operational schema into a Star Schema dimensional model designed for high-performance OLAP queries and BI reporting.
> 
> At the center is our transaction fact table, `fact_earthquake_weather_events`, surrounded by six conformed dimensions:
> `dim_date`, `dim_time`, `dim_location` with climate latitude bands, `dim_source`, `dim_weather_condition`, and `dim_alert_severity`.
> 
> In `src/transform_star.py`, we also calculate derived scientific metrics, such as Gutenberg-Richter **seismic energy in Joules**, calculated as $10^{4.8 + 1.5 \times M}$."

**[ACTION: Switch to Terminal and run:]**
```bash
python3 src/transform_star.py
```

**[POINT ON SCREEN: Point to the console output showing dimension counts and analytical view queries:]**
> "The transformation runs using Kimball dimension lookups to ensure surrogate key stability across incremental loads. It instantly populates our fact table and outputs our executive summary views right in the console."

---

### Section 5: Databricks Cloud Platform & Medallion Architecture [3:25 – 4:20]

**[DISPLAY ON SCREEN: Open Databricks Workspace UI or `src/databricks_medallion_pipeline.py` / `docs/databricks_guide.md`]**

> "Now, let's examine our cloud implementation on the **Databricks Platform**.
> In `src/databricks_medallion_pipeline.py`, we implemented the full **Medallion Architecture** using **PySpark** and **Delta Lake**:
> 
> 1. **Bronze Layer**: We ingest the landing zone JSON directly into an append-only Delta Lake table, preserving complete raw audit history and file lineage.
> 2. **Silver Layer**: Using PySpark, we explode the raw record arrays, cast strict data types, validate geospatial bounds between minus 90 and plus 90, and deduplicate with window functions: `row_number().over(Window.partitionBy('earthquake_id').orderBy(col('updated_time_epoch_ms').desc()))`. The cleaned table is partitioned by `event_date`.
> 3. **Gold Layer**: We generate dimensional Delta tables, compute the fact table with derived energy metrics, and apply Delta Lake **Z-ORDER clustering** on magnitude and date for lightning-fast analytical queries."

---

### Section 6: Final Analytical Dashboard & Conclusion [4:20 – 5:00]

**[ACTION: In Terminal run: `open docs/dashboard.html` $\to$ Bring Web Browser to Full Screen showing the Live Dashboard]**

**[DISPLAY ON SCREEN: Interactive Analytical Dashboard (`docs/dashboard.html`)]**

> "Finally, let's look at our reporting layer.
> Here is our interactive analytical dashboard, generated directly from our Gold Star Schema tables.
> 
> At the top, executive KPI cards display our total events, maximum magnitude (a 5.0 magnitude event off the coast of Chile), average depth of 19.2 kilometers, and total seismic energy release.
> 
> Below, our visual distribution charts compare regional frequency—showing active clusters in California and Alaska—alongside simultaneous weather conditions like overcast skies and fog at the epicenters.
> 
> Our interactive data table lets stakeholders filter by magnitude tier, search by region, and view correlated temperatures and wind speeds in real time."

**[POINT ON SCREEN: Switch camera back to speaker or highlight the summary footer]**

> "All pipeline code, SQL DDL scripts, sample landing data, and unit tests are committed and verified in our GitHub repository.
> 
> Thank you!"

---

## Presenter Rehearsal Checklist

- [ ] **Desktop Setup**: Keep VS Code on the left half and Chrome browser on the right half.
- [ ] **Open Tabs in VS Code**:
  1. `landing_zone/sample_earthquake_weather_raw.json`
  2. `docs/er_diagram_3nf.md`
  3. `docs/star_schema_diagram.md`
  4. `src/databricks_medallion_pipeline.py`
- [ ] **Pre-test Commands**: Verify `python3 src/ingest.py --limit 15` runs in under 6 seconds.
- [ ] **Audio/Mic**: Test microphone volume and record in a quiet room at 1080p resolution.
- [ ] **Timer**: Use a phone stopwatch to stay right at the 50-second mark per section.
