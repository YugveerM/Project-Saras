# Deduplication & Event Evolution Strategy

This document details the deduplication, idempotency, and update management architecture for **Track A: Earthquake & Weather Alerts Data Pipeline**.

---

## 1. Problem Statement & Event Dynamics

### Seismic Event Mutation (USGS)
Earthquake records are **mutable streaming events**:
1. **Initial Report**: An automated sensor alert registers within minutes with status `"automatic"`, approximate magnitude, and preliminary depth.
2. **Human Review**: A seismologist refines the location, recalculates magnitude (e.g., changing from local magnitude `ml` to moment magnitude `mw`), and updates status to `"reviewed"`.
3. **Crowdsourced Intensity Updates**: Citizen "Did You Feel It?" (DYFI) felt reports (`felt`), Community Decimal Intensity (`cdi`), and Modified Mercalli Intensity (`mmi`) stream in over subsequent hours.
4. **Tsunami Alerts**: Tsunami hazard centers issue or revoke warnings (`tsunami` flag toggles between `0` and `1`).

Each update retains the identical USGS event identifier (e.g., `ak024ff001`), but advances the `updated` timestamp (in milliseconds epoch).

### Meteorological Observations (Open-Meteo)
Weather conditions sampled at the earthquake coordinate represent snapshot measurements. Re-ingesting a landing zone file or querying the same event must **not** create redundant duplicate weather observations.

---

## 2. Key Identification & Deterministic Hash Functions

| Entity | Natural Business Key | Primary / Surrogate Key | Deduplication Strategy |
|---|---|---|---|
| **Earthquakes** | `earthquake.id` (e.g. `ak024ff001`) | `earthquake_id` (USGS ID) | **Upsert / Merge** on `earthquake_id`, retaining latest `updated_time_epoch_ms`. |
| **Locations** | Lat/Lon rounded to 4 decimals (~11m precision) | `location_id` = `MD5(ROUND(lat, 4) \|\| ',' \|\| ROUND(lon, 4))` | **Insert Ignore / Idempotent Key**. Multiple earthquakes near the same coordinates link to one location row. |
| **Weather Observations** | `earthquake_id` + `observation_time` | `observation_id` = `MD5(earthquake_id \|\| '_' \|\| observation_time_utc)` | **Insert Ignore / Upsert** on `observation_id`. |
| **Sources** | USGS network code (`ak`, `ci`, `us`) | `source_code` | **Static Seed / Insert Ignore**. |

---

## 3. Deduplication Implementation Across Layers

### Layer 1: Ingestion Pacing & Landing Zone
- Batch IDs are timestamped: `earthquake_weather_raw_YYYYMMDD_HHMMSS.json`.
- Each ingested record captures `ingested_at` and `batch_id` metadata.
- Repeated ingestion of the same feed does not overwrite historical snapshots, preserving raw data lineage in the Bronze layer.

### Layer 2: Normalized Relational Loading (SQL / SQLite / Postgres)

#### A. Earthquake UPSERT Logic:
```sql
INSERT INTO earthquakes (
    earthquake_id, location_id, source_code,
    event_time_epoch_ms, event_time_utc,
    updated_time_epoch_ms, updated_time_utc,
    magnitude, magnitude_type, depth_km,
    felt_reports, cdi, mmi, alert_level,
    tsunami_flag, significance, status, event_type, usgs_url
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(earthquake_id) DO UPDATE SET
    updated_time_epoch_ms = excluded.updated_time_epoch_ms,
    updated_time_utc = excluded.updated_time_utc,
    magnitude = excluded.magnitude,
    magnitude_type = excluded.magnitude_type,
    depth_km = excluded.depth_km,
    felt_reports = excluded.felt_reports,
    cdi = excluded.cdi,
    mmi = excluded.mmi,
    alert_level = excluded.alert_level,
    tsunami_flag = excluded.tsunami_flag,
    significance = excluded.significance,
    status = excluded.status
WHERE excluded.updated_time_epoch_ms > earthquakes.updated_time_epoch_ms;
```
> **Notice**: The `WHERE excluded.updated_time_epoch_ms > earthquakes.updated_time_epoch_ms` guard ensures out-of-order late arrivals cannot overwrite newer records with stale data.

#### B. Location Idempotency:
```sql
INSERT OR IGNORE INTO locations (
    location_id, place_description, latitude, longitude, elevation_m, timezone
) VALUES (?, ?, ?, ?, ?, ?);
```

#### C. Weather Observation Idempotency:
```sql
INSERT OR IGNORE INTO weather_observations (
    observation_id, earthquake_id, location_id, weather_code,
    observation_time_utc, temperature_2m_c, apparent_temperature_c,
    relative_humidity_pct, precipitation_mm, rain_mm,
    wind_speed_10m_kmh, wind_direction_10m_deg, surface_pressure_hpa
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
```

---

## 4. PySpark & Delta Lake (Databricks Medallion Architecture)

In the Databricks Medallion pipeline, deduplication occurs at both the **Silver** transition (cleansing) and **Gold** transition (star schema modeling):

### Pattern A: Window Function Deduplication (PySpark Silver Cleanse)
When batch files contain multiple updates for the same earthquake within the same microbatch or window:

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

window_spec = Window.partitionBy("earthquake_id").orderBy(col("updated_time_epoch_ms").desc())

deduped_earthquakes_df = (
    bronze_earthquakes_df
    .withColumn("row_num", row_number().over(window_spec))
    .filter(col("row_num") == 1)
    .drop("row_num")
)
```

### Pattern B: Delta Lake `MERGE INTO` (ACID Upsert)
Merging updates into Delta Lake Silver & Gold tables:

```python
from delta.tables import DeltaTable

silver_delta_table = DeltaTable.forName(spark, "silver_earthquakes")

silver_delta_table.alias("target").merge(
    source=deduped_earthquakes_df.alias("source"),
    condition="target.earthquake_id = source.earthquake_id"
).whenMatchedUpdate(
    condition="source.updated_time_epoch_ms > target.updated_time_epoch_ms",
    set={
        "magnitude": "source.magnitude",
        "magnitude_type": "source.magnitude_type",
        "depth_km": "source.depth_km",
        "felt_reports": "source.felt_reports",
        "cdi": "source.cdi",
        "mmi": "source.mmi",
        "alert_level": "source.alert_level",
        "tsunami_flag": "source.tsunami_flag",
        "significance": "source.significance",
        "status": "source.status",
        "updated_time_epoch_ms": "source.updated_time_epoch_ms",
        "updated_time_utc": "source.updated_time_utc"
    }
).whenNotMatchedInsertAll().execute()
```

---

## 5. Summary of Deduplication Guarantees

| Ingestion Scenario | Pipeline Behavior | Result |
|---|---|---|
| Same feed ingested twice | `ON CONFLICT` / Delta `MERGE` recognizes existing key | 0 redundant records created; zero state drift. |
| Seismologist upgrades magnitude from 4.1 to 4.5 | `updated_time` increases; update condition triggers | Row updated in-place with latest metrics. |
| Out-of-order network arrival (stale packet arrives after newer packet) | Guard `source.updated > target.updated` rejects stale payload | State remains at newest known truth. |
| 10 earthquakes occur in same 10-mile radius | Deterministic location hashing identifies coordinate cluster | Locations table stores distinct coordinates without repetition. |
