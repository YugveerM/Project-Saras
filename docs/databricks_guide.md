# Databricks Medallion Lakehouse Deployment Guide

This guide describes how to configure, deploy, and execute the **Earthquake & Weather Alerts Data Pipeline** on the **Databricks Platform** using **PySpark** and **Delta Lake**.

---

## 1. Architecture Overview (Medallion Layers in Databricks)

```mermaid
flowchart LR
    A[USGS & Open-Meteo Ingestion] --> B[Landing Zone / DBFS]
    B --> C[Bronze Delta Table<br/><i>Raw Append-Only</i>]
    C --> D[Silver Delta Table<br/><i>Cleaned, Deduplicated & Partitioned</i>]
    D --> E[Gold Delta Tables<br/><i>Star Schema Facts & Dims</i>]
    E --> F[Databricks SQL / Dashboards]
```

### Layer Details:
- **Bronze (`bronze_earthquake_weather`)**: Stores the ingested raw JSON records verbatim. Schema evolution (`mergeSchema = true`) preserves all upstream metadata, file lineages, and arrival timestamps.
- **Silver (`silver_earthquake_weather`)**: Explodes the nested arrays, casts strict types, enforces coordinate and magnitude quality bounds, and deduplicates records using PySpark window rank ordering over `updated_time_epoch_ms`. Partitioned by `event_date`.
- **Gold (`gold_fact_earthquake_weather_events` & Dimensions)**: Conformed Star Schema dimensional Delta tables. Derives Gutenberg-Richter seismic energy ($10^{4.8 + 1.5 \times M}$) and generates daily/regional aggregated views.

---

## 2. Cluster Prerequisites & Setup

1. **Databricks Runtime (DBR)**: Version 13.3 LTS or higher (includes Apache Spark 3.4.1+, Delta Lake 2.4+).
2. **Cluster Worker Configuration**:
   - Single Node (for development/testing): `Standard_D4s_v5` or `i3.xlarge`.
   - Multi-Node (for high-volume historical batches): 2-4 worker nodes with Autoscaling enabled.
3. **Environment Variables**:
   In the cluster configuration, add:
   ```bash
   DATABRICKS_PIPELINE_BASE=/dbfs/FileStore/project_saras
   ```

---

## 3. Importing and Running the Pipeline in Databricks

### Option A: Running as an Interactive Databricks Notebook
1. Navigate to your Databricks Workspace.
2. Click **Workspace** $\to$ **Users** $\to$ `[Your User]` $\to$ **Import**.
3. Select **File** and upload `src/databricks_medallion_pipeline.py` (formatted with `# COMMAND ----------` cells).
4. Attach the notebook to your active running cluster.
5. Upload the sample landing file:
   ```python
   # In a notebook cell:
   dbutils.fs.mkdirs("/tmp/project_saras/landing_zone")
   dbutils.fs.cp("file:/Workspace/path/to/sample_earthquake_weather_raw.json", "/tmp/project_saras/landing_zone/")
   ```
6. Click **Run All** to execute Bronze, Silver, and Gold transitions.

### Option B: Running as a Databricks Job / Workflow
1. Navigate to **Workflows** $\to$ **Jobs** $\to$ **Create Job**.
2. Set **Task Type** to `Python Script` or `Notebook`.
3. Point to `src/databricks_medallion_pipeline.py`.
4. Set Schedule to trigger periodically (e.g., hourly cron `0 * * * *`).
5. Run the job and inspect task status and execution metrics in the **Runs** tab.

---

## 4. Delta Lake Optimization Commands

In Databricks SQL or a notebook cell, run the following Delta Lake maintenance and performance commands:

```sql
-- 1. Optimize Silver table with Z-ORDER on high-cardinality filters
OPTIMIZE delta.`/tmp/project_saras/delta/silver/silver_earthquake_weather`
ZORDER BY (earthquake_id, magnitude);

-- 2. Optimize Gold Fact table for star-schema analytical joins
OPTIMIZE delta.`/tmp/project_saras/delta/gold/fact_earthquake_weather_events`
ZORDER BY (date_key, location_key, magnitude);

-- 3. Delta Table History Audit (Time Travel)
DESCRIBE HISTORY delta.`/tmp/project_saras/delta/silver/silver_earthquake_weather`;
```

---

## 5. Databricks SQL Dashboard Queries

Once tables are written, register them in the Databricks Metastore / Unity Catalog:

```sql
CREATE DATABASE IF NOT EXISTS earthquake_weather_analytics;

CREATE TABLE IF NOT EXISTS earthquake_weather_analytics.gold_fact_events
USING DELTA
LOCATION '/tmp/project_saras/delta/gold/fact_earthquake_weather_events';

-- Sample Analytical Query for Databricks Dashboard Visualizations:
SELECT
    f.date_key,
    COUNT(f.earthquake_id) AS total_earthquakes,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude,
    ROUND(MAX(f.magnitude), 2) AS max_magnitude,
    ROUND(AVG(f.temperature_2m_c), 1) AS avg_temp_c,
    ROUND(AVG(f.wind_speed_10m_kmh), 1) AS avg_wind_speed,
    SUM(f.tsunami_flag) AS tsunami_alerts_count
FROM earthquake_weather_analytics.gold_fact_events f
GROUP BY f.date_key
ORDER BY f.date_key DESC;
```
