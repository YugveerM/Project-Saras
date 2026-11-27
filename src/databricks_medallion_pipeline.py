# Databricks notebook source
# COMMAND ----------
"""
Databricks Medallion Architecture Pipeline (Bronze -> Silver -> Gold)
Track A: Geospatial Earthquake & Weather Alerts Data Pipeline

Implements Medallion Architecture using PySpark and Delta Lake:
  - Bronze: Raw landing layer (Delta Lake append-only raw JSON ingestion)
  - Silver: Cleaned, validated, deduplicated, and typed relational tables
  - Gold: Star Schema fact and dimension tables + analytical business aggregates

Author: Project Saras Team
Platform: Databricks Runtime (DBR 13.x+ / Spark 3.4+)
"""

# COMMAND ----------
# MAGIC %md
# MAGIC # 1. Cluster Setup & Environment Configuration

# COMMAND ----------
import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, expr, from_json, to_timestamp, from_unixtime,
    when, lit, round as spark_round, current_timestamp,
    input_file_name, row_number, coalesce, pow, abs as spark_abs,
    date_format, hour, minute, dayofmonth, month, year, dayofweek,
    substring
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, IntegerType, ArrayType, BooleanType, TimestampType
)
from pyspark.sql.window import Window

# Initialize or get active Databricks SparkSession
spark = SparkSession.builder \
    .appName("EarthquakeWeather_Medallion_Pipeline") \
    .getOrCreate()

# Base storage paths (supports DBFS, ADLS gen2, AWS S3, or local workspace storage)
BASE_DIR = os.getenv("DATABRICKS_PIPELINE_BASE", "/tmp/project_saras")
LANDING_PATH = os.path.join(BASE_DIR, "landing_zone")
BRONZE_DELTA_PATH = os.path.join(BASE_DIR, "delta/bronze")
SILVER_DELTA_PATH = os.path.join(BASE_DIR, "delta/silver")
GOLD_DELTA_PATH = os.path.join(BASE_DIR, "delta/gold")

print(f"Pipeline Configured with Base Path: {BASE_DIR}")

# COMMAND ----------
# MAGIC %md
# MAGIC # 2. Bronze Layer: Raw Ingestion into Delta Lake
# MAGIC - Preserves complete raw payload without schema mutations
# MAGIC - Adds metadata: ingestion timestamp, source file name, batch ID

# COMMAND ----------
def run_bronze_layer(landing_path: str, bronze_output_path: str):
    """Ingests raw JSON landing files into Bronze Delta Lake table."""
    print(">>> [BRONZE] Ingesting raw JSON into Bronze Delta table...")

    # Define schema for raw payload wrapper
    raw_schema = StructType([
        StructField("metadata", StructType([
            StructField("batch_id", StringType(), True),
            StructField("ingested_at_utc", StringType(), True),
            StructField("feed_source", StringType(), True),
            StructField("total_earthquakes_found", IntegerType(), True),
            StructField("processed_earthquakes_count", IntegerType(), True),
            StructField("weather_lookups_successful", IntegerType(), True)
        ]), True),
        StructField("records", ArrayType(
            StructType([
                StructField("ingestion_metadata", StructType([
                    StructField("batch_id", StringType(), True),
                    StructField("ingested_at", StringType(), True),
                    StructField("pipeline_track", StringType(), True)
                ]), True),
                StructField("earthquake", StructType([
                    StructField("id", StringType(), True),
                    StructField("properties", StructType([
                        StructField("mag", DoubleType(), True),
                        StructField("place", StringType(), True),
                        StructField("time", LongType(), True),
                        StructField("updated", LongType(), True),
                        StructField("felt", IntegerType(), True),
                        StructField("cdi", DoubleType(), True),
                        StructField("mmi", DoubleType(), True),
                        StructField("alert", StringType(), True),
                        StructField("status", StringType(), True),
                        StructField("tsunami", IntegerType(), True),
                        StructField("sig", IntegerType(), True),
                        StructField("net", StringType(), True),
                        StructField("code", StringType(), True),
                        StructField("magType", StringType(), True),
                        StructField("type", StringType(), True),
                        StructField("title", StringType(), True),
                        StructField("url", StringType(), True)
                    ]), True),
                    StructField("geometry", StructType([
                        StructField("coordinates", StructType([
                            StructField("longitude", DoubleType(), True),
                            StructField("latitude", DoubleType(), True),
                            StructField("depth_km", DoubleType(), True)
                        ]), True)
                    ]), True)
                ]), True),
                StructField("weather", StructType([
                    StructField("elevation", DoubleType(), True),
                    StructField("timezone", StringType(), True),
                    StructField("current", StructType([
                        StructField("time", StringType(), True),
                        StructField("temperature_2m", DoubleType(), True),
                        StructField("relative_humidity_2m", DoubleType(), True),
                        StructField("apparent_temperature", DoubleType(), True),
                        StructField("precipitation", DoubleType(), True),
                        StructField("rain", DoubleType(), True),
                        StructField("weather_code", IntegerType(), True),
                        StructField("wind_speed_10m", DoubleType(), True),
                        StructField("wind_direction_10m", DoubleType(), True),
                        StructField("surface_pressure", DoubleType(), True)
                    ]), True)
                ]), True)
            ])
        ), True)
    ])

    raw_df = spark.read \
        .schema(raw_schema) \
        .option("multiline", "true") \
        .json(landing_path)

    bronze_df = raw_df \
        .withColumn("bronze_ingested_at", current_timestamp()) \
        .withColumn("bronze_input_file", input_file_name())

    # Write to Bronze Delta table (append mode with schema evolution enabled)
    (
        bronze_df.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .save(bronze_output_path)
    )

    print(f">>> [BRONZE] Ingestion completed. Saved to Delta table at {bronze_output_path}")
    return bronze_df

# COMMAND ----------
# MAGIC %md
# MAGIC # 3. Silver Layer: Cleansing, Parsing, and Deduplication
# MAGIC - Flattens the array of records
# MAGIC - Validates coordinates: `-90 <= lat <= 90` and `-180 <= lon <= 180`
# MAGIC - Deduplicates using window functions: keeps latest `updated` record for each `earthquake_id`
# MAGIC - Partitions by event date for query pruning

# COMMAND ----------
def run_silver_layer(bronze_path: str, silver_base_path: str):
    """Processes Bronze Delta data into cleansed, typed, and deduplicated Silver Delta tables."""
    print(">>> [SILVER] Cleansing, exploding records, and deduplicating...")

    bronze_df = spark.read.format("delta").load(bronze_path)

    # Explode array of records
    exploded_df = bronze_df.select(
        col("bronze_ingested_at"),
        expr("explode(records)").alias("record")
    )

    parsed_df = exploded_df.select(
        # Earthquake keys & properties
        col("record.earthquake.id").alias("earthquake_id"),
        col("record.earthquake.properties.net").alias("source_network"),
        col("record.earthquake.properties.place").alias("place_description"),
        col("record.earthquake.geometry.coordinates.latitude").alias("latitude"),
        col("record.earthquake.geometry.coordinates.longitude").alias("longitude"),
        col("record.earthquake.geometry.coordinates.depth_km").alias("depth_km"),
        col("record.earthquake.properties.mag").alias("magnitude"),
        col("record.earthquake.properties.magType").alias("magnitude_type"),
        col("record.earthquake.properties.time").alias("event_time_epoch_ms"),
        to_timestamp(from_unixtime(col("record.earthquake.properties.time") / 1000)).alias("event_time_utc"),
        col("record.earthquake.properties.updated").alias("updated_time_epoch_ms"),
        to_timestamp(from_unixtime(col("record.earthquake.properties.updated") / 1000)).alias("updated_time_utc"),
        coalesce(col("record.earthquake.properties.felt"), lit(0)).alias("felt_reports"),
        col("record.earthquake.properties.cdi").alias("cdi"),
        col("record.earthquake.properties.mmi").alias("mmi"),
        col("record.earthquake.properties.alert").alias("alert_level"),
        coalesce(col("record.earthquake.properties.tsunami"), lit(0)).alias("tsunami_flag"),
        col("record.earthquake.properties.sig").alias("significance"),
        col("record.earthquake.properties.status").alias("status"),
        col("record.earthquake.properties.url").alias("usgs_url"),

        # Weather observations
        col("record.weather.elevation").alias("elevation_m"),
        col("record.weather.timezone").alias("weather_timezone"),
        to_timestamp(col("record.weather.current.time")).alias("weather_observation_time"),
        col("record.weather.current.temperature_2m").alias("temperature_2m_c"),
        col("record.weather.current.apparent_temperature").alias("apparent_temperature_c"),
        col("record.weather.current.relative_humidity_2m").alias("relative_humidity_pct"),
        coalesce(col("record.weather.current.precipitation"), lit(0.0)).alias("precipitation_mm"),
        coalesce(col("record.weather.current.rain"), lit(0.0)).alias("rain_mm"),
        col("record.weather.current.weather_code").alias("weather_code"),
        col("record.weather.current.wind_speed_10m").alias("wind_speed_10m_kmh"),
        col("record.weather.current.wind_direction_10m").alias("wind_direction_10m_deg"),
        col("record.weather.current.surface_pressure").alias("surface_pressure_hpa")
    )

    # 1. Validation & Data Quality Filter
    valid_df = parsed_df.filter(
        col("earthquake_id").isNotNull() &
        col("latitude").between(-90.0, 90.0) &
        col("longitude").between(-180.0, 180.0) &
        col("magnitude").isNotNull()
    )

    # 2. Deduplication via Window Specification:
    # Partition by earthquake_id and order by updated timestamp descending
    dedup_window = Window.partitionBy("earthquake_id").orderBy(col("updated_time_epoch_ms").desc())

    silver_cleaned_df = valid_df \
        .withColumn("row_rank", row_number().over(dedup_window)) \
        .filter(col("row_rank") == 1) \
        .drop("row_rank") \
        .withColumn("event_date", date_format(col("event_time_utc"), "yyyy-MM-dd"))

    # Write to Silver Delta Table partitioned by event_date
    silver_table_path = os.path.join(silver_base_path, "silver_earthquake_weather")
    (
        silver_cleaned_df.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .option("mergeSchema", "true") \
        .save(silver_table_path)
    )

    print(f">>> [SILVER] Cleansed & Deduplicated Delta table written to {silver_table_path}")
    return silver_cleaned_df

# COMMAND ----------
# MAGIC %md
# MAGIC # 4. Gold Layer: Star Schema Modeling & Business Aggregates
# MAGIC - Builds Dimension Tables (`dim_date`, `dim_location`, `dim_weather_condition`, `dim_alert_severity`)
# MAGIC - Builds Fact Table (`fact_earthquake_weather_events`) with Gutenberg-Richter Seismic Energy metric
# MAGIC - Generates business summary tables with Delta Lake optimization

# COMMAND ----------
def run_gold_layer(silver_base_path: str, gold_base_path: str):
    """Transforms Silver Delta table into Star Schema Dimensions and Fact tables."""
    print(">>> [GOLD] Generating Star Schema Dimensions and Fact Table...")

    silver_table_path = os.path.join(silver_base_path, "silver_earthquake_weather")
    silver_df = spark.read.format("delta").load(silver_table_path)

    # -------------------------------------------------------------
    # Dimension 1: Date Dimension
    # -------------------------------------------------------------
    dim_date = silver_df.select("event_time_utc").distinct() \
        .withColumn("date_key", date_format(col("event_time_utc"), "yyyyMMdd").cast(IntegerType())) \
        .withColumn("full_date", date_format(col("event_time_utc"), "yyyy-MM-dd")) \
        .withColumn("day_of_week", dayofweek(col("event_time_utc"))) \
        .withColumn("day_name", date_format(col("event_time_utc"), "EEEE")) \
        .withColumn("day_of_month", dayofmonth(col("event_time_utc"))) \
        .withColumn("month", month(col("event_time_utc"))) \
        .withColumn("month_name", date_format(col("event_time_utc"), "MMMM")) \
        .withColumn("quarter", date_format(col("event_time_utc"), "Q").cast(IntegerType())) \
        .withColumn("year", year(col("event_time_utc"))) \
        .withColumn("is_weekend", when(col("day_of_week").isin(1, 7), lit(1)).otherwise(lit(0))) \
        .drop("event_time_utc").dropDuplicates(["date_key"])

    dim_date.write.format("delta").mode("overwrite").save(os.path.join(gold_base_path, "dim_date"))

    # -------------------------------------------------------------
    # Dimension 2: Location Dimension
    # -------------------------------------------------------------
    dim_location = silver_df.select(
        col("place_description"),
        col("latitude"),
        col("longitude"),
        col("elevation_m")
    ).distinct() \
        .withColumn("location_key", spark_abs(expr("hash(latitude, longitude)") % 10000000)) \
        .withColumn("latitude_band",
            when(spark_abs(col("latitude")) >= 66.5, lit("Polar"))
            .when(spark_abs(col("latitude")) >= 35.0, lit("Temperate"))
            .when(spark_abs(col("latitude")) >= 23.5, lit("Subtropical"))
            .otherwise(lit("Tropical"))
        ) \
        .withColumn("elevation_tier",
            when(col("elevation_m") < 200, lit("Lowland (<200m)"))
            .when(col("elevation_m") < 1000, lit("Mid-elevation (200-1000m)"))
            .when(col("elevation_m") < 2500, lit("Highland (1000-2500m)"))
            .otherwise(lit("Alpine (>2500m)"))
        ) \
        .dropDuplicates(["location_key"])

    dim_location.write.format("delta").mode("overwrite").save(os.path.join(gold_base_path, "dim_location"))

    # -------------------------------------------------------------
    # Dimension 3: Alert & Severity Dimension
    # -------------------------------------------------------------
    dim_severity = silver_df.select("alert_level", "magnitude", "tsunami_flag").distinct() \
        .withColumn("severity_key", spark_abs(expr("hash(alert_level, magnitude, tsunami_flag)") % 100000)) \
        .withColumn("alert_level", coalesce(col("alert_level"), lit("none"))) \
        .withColumn("magnitude_category",
            when(col("magnitude") < 2.0, lit("Micro (<2.0)"))
            .when(col("magnitude") < 4.0, lit("Minor (2.0-3.9)"))
            .when(col("magnitude") < 5.0, lit("Light (4.0-4.9)"))
            .when(col("magnitude") < 6.0, lit("Moderate (5.0-5.9)"))
            .when(col("magnitude") < 7.0, lit("Strong (6.0-6.9)"))
            .when(col("magnitude") < 8.0, lit("Major (7.0-7.9)"))
            .otherwise(lit("Great (8.0+)"))
        ) \
        .withColumn("tsunami_hazard_level",
            when(col("tsunami_flag") == 1, lit("Tsunami Warning Active")).otherwise(lit("No Threat"))
        ) \
        .dropDuplicates(["severity_key"])

    dim_severity.write.format("delta").mode("overwrite").save(os.path.join(gold_base_path, "dim_alert_severity"))

    # -------------------------------------------------------------
    # Fact Table: fact_earthquake_weather_events
    # -------------------------------------------------------------
    fact_df = silver_df \
        .withColumn("date_key", date_format(col("event_time_utc"), "yyyyMMdd").cast(IntegerType())) \
        .withColumn("time_key", (hour(col("event_time_utc")) * 100 + minute(col("event_time_utc"))).cast(IntegerType())) \
        .withColumn("location_key", spark_abs(expr("hash(latitude, longitude)") % 10000000)) \
        .withColumn("severity_key", spark_abs(expr("hash(alert_level, magnitude, tsunami_flag)") % 100000)) \
        .withColumn("weather_condition_key", coalesce(col("weather_code"), lit(0))) \
        .withColumn("seismic_energy_joules", spark_round(pow(lit(10.0), lit(4.8) + lit(1.5) * col("magnitude")), 2))

    fact_final = fact_df.select(
        col("earthquake_id"),
        col("date_key"),
        col("time_key"),
        col("location_key"),
        col("severity_key"),
        col("weather_condition_key"),
        col("magnitude"),
        col("depth_km"),
        col("significance"),
        col("felt_reports"),
        col("cdi"),
        col("mmi"),
        col("tsunami_flag"),
        col("temperature_2m_c"),
        col("apparent_temperature_c"),
        col("relative_humidity_pct"),
        col("precipitation_mm"),
        col("wind_speed_10m_kmh"),
        col("surface_pressure_hpa"),
        col("seismic_energy_joules")
    )

    fact_table_path = os.path.join(gold_base_path, "fact_earthquake_weather_events")
    (
        fact_final.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("date_key") \
        .save(fact_table_path)
    )

    print(f">>> [GOLD] Fact & Dimension Delta tables written to {gold_base_path}")

    # -------------------------------------------------------------
    # Gold Business Aggregates (Analytics Layer)
    # -------------------------------------------------------------
    agg_regional = fact_final \
        .groupBy("date_key") \
        .agg(
            expr("count(earthquake_id)").alias("total_earthquake_events"),
            spark_round(expr("avg(magnitude)"), 2).alias("avg_magnitude"),
            spark_round(expr("max(magnitude)"), 2).alias("max_magnitude"),
            spark_round(expr("avg(depth_km)"), 2).alias("avg_depth_km"),
            spark_round(expr("avg(temperature_2m_c)"), 1).alias("avg_temp_c"),
            spark_round(expr("avg(wind_speed_10m_kmh)"), 1).alias("avg_wind_speed_kmh"),
            expr("sum(tsunami_flag)").alias("total_tsunami_warnings")
        )

    agg_regional_path = os.path.join(gold_base_path, "agg_daily_seismic_weather_summary")
    agg_regional.write.format("delta").mode("overwrite").save(agg_regional_path)
    print(f">>> [GOLD] Daily Seismic & Weather Aggregation written to {agg_regional_path}")

    return fact_final

# COMMAND ----------
# MAGIC %md
# MAGIC # 5. Pipeline Orchestrator Execution Entrypoint

# COMMAND ----------
def run_full_medallion_pipeline():
    """Runs Bronze, Silver, and Gold Medallion Architecture pipeline stages."""
    print("=================================================================")
    print("STARTING DATABRICKS MEDALLION PIPELINE EXECUTION")
    print("=================================================================")

    start_time = datetime.now()
    run_bronze_layer(LANDING_PATH, BRONZE_DELTA_PATH)
    run_silver_layer(BRONZE_DELTA_PATH, SILVER_DELTA_PATH)
    run_gold_layer(SILVER_DELTA_PATH, GOLD_DELTA_PATH)
    elapsed = (datetime.now() - start_time).total_seconds()

    print("=================================================================")
    print(f"PIPELINE COMPLETED SUCCESSFULLY IN {elapsed:.2f} SECONDS")
    print("=================================================================")

if __name__ == "__main__":
    run_full_medallion_pipeline()
