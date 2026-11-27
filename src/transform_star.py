#!/usr/bin/env python3
"""
Star Schema Transformation ETL Script
Track A - Geospatial Earthquake & Weather Alerts Pipeline

Extracts clean normalized records from the 3NF database (or landing files),
generates dimension surrogate keys with Kimball dimension lookups, computes
analytical derived metrics (such as Gutenberg-Richter seismic energy), and
populates the Star Schema fact and dimension tables for OLAP reporting.
"""

import argparse
import datetime
import hashlib
import math
import os
import re
import sqlite3
import sys
from typing import Dict, List, Optional, Tuple

import pandas as pd


def make_surrogate_key(text: str, modulo: int = 10000000) -> int:
    """Generates a strictly deterministic surrogate integer key from a string."""
    return int(hashlib.md5(text.encode("utf-8")).hexdigest()[:7], 16) % modulo + 1


def get_latitude_band(lat: float) -> str:
    """Categorizes latitude into standard geographical climate zones."""
    abs_lat = abs(lat)
    if abs_lat >= 66.5:
        return "Polar"
    elif abs_lat >= 35.0:
        return "Temperate"
    elif abs_lat >= 23.5:
        return "Subtropical"
    else:
        return "Tropical"


def get_elevation_tier(elevation_m: Optional[float]) -> str:
    """Categorizes elevation into altitude tiers."""
    if elevation_m is None:
        return "Unknown"
    if elevation_m < 200:
        return "Lowland (<200m)"
    elif elevation_m < 1000:
        return "Mid-elevation (200-1000m)"
    elif elevation_m < 2500:
        return "Highland (1000-2500m)"
    else:
        return "Alpine (>2500m)"


def parse_country_or_state(place: str) -> str:
    """Extracts country or US state from USGS place text (e.g., '86 km NW of Karluk, Alaska' -> 'Alaska')."""
    if not place:
        return "Unknown"
    if "," in place:
        parts = place.split(",")
        return parts[-1].strip()
    return "Offshore / Oceanic"


def get_magnitude_category(mag: float) -> str:
    """Classifies Richter magnitude scale into standard geological tiers."""
    if mag < 2.0:
        return "Micro (<2.0)"
    elif mag < 4.0:
        return "Minor (2.0-3.9)"
    elif mag < 5.0:
        return "Light (4.0-4.9)"
    elif mag < 6.0:
        return "Moderate (5.0-5.9)"
    elif mag < 7.0:
        return "Strong (6.0-6.9)"
    elif mag < 8.0:
        return "Major (7.0-7.9)"
    else:
        return "Great (8.0+)"


def get_time_of_day(hour: int) -> str:
    """Returns diurnal classification based on 24h hour."""
    if 5 <= hour < 12:
        return "Morning"
    elif 12 <= hour < 17:
        return "Afternoon"
    elif 17 <= hour < 21:
        return "Evening"
    else:
        return "Night"


def get_weather_attributes(code: Optional[int]) -> Tuple[str, str, str]:
    """Returns (Condition Name, Precipitation Category, Severity Tier) for WMO code."""
    if code is None:
        return ("Unknown Weather", "None", "Normal")
    mapping = {
        0: ("Clear sky", "None", "Normal"),
        1: ("Mainly clear", "None", "Normal"),
        2: ("Partly cloudy", "None", "Normal"),
        3: ("Overcast", "None", "Normal"),
        45: ("Fog", "None", "Moderate"),
        48: ("Depositing rime fog", "None", "Moderate"),
        51: ("Light drizzle", "Drizzle", "Normal"),
        53: ("Moderate drizzle", "Drizzle", "Moderate"),
        55: ("Dense drizzle", "Drizzle", "Moderate"),
        61: ("Slight rain", "Rain", "Normal"),
        63: ("Moderate rain", "Rain", "Moderate"),
        65: ("Heavy rain", "Rain", "Severe"),
        71: ("Slight snow fall", "Snow", "Moderate"),
        73: ("Moderate snow fall", "Snow", "Moderate"),
        75: ("Heavy snow fall", "Snow", "Severe"),
        77: ("Snow grains", "Snow", "Moderate"),
        80: ("Slight rain showers", "Rain", "Normal"),
        81: ("Moderate rain showers", "Rain", "Moderate"),
        82: ("Violent rain showers", "Rain", "Severe"),
        85: ("Slight snow showers", "Snow", "Moderate"),
        86: ("Heavy snow showers", "Snow", "Severe"),
        95: ("Thunderstorm", "Thunderstorm", "Severe"),
        96: ("Thunderstorm with slight hail", "Thunderstorm", "Severe"),
        99: ("Thunderstorm with heavy hail", "Thunderstorm", "Severe")
    }
    return mapping.get(code, (f"Weather Code {code}", "Precipitation", "Moderate"))


def calculate_seismic_energy(mag: float) -> float:
    """Calculates approximate seismic energy release in Joules: E = 10^(4.8 + 1.5 * M)."""
    exponent = 4.8 + 1.5 * max(0.0, mag)
    return round(math.pow(10, exponent), 2)


def run_transformations(db_path: str, star_ddl_path: str, clean_start: bool = False):
    """Orchestrates transformation from 3NF tables into Star Schema."""
    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Database not found at {db_path}. Please run load_normalized.py first.")

    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")

    with open(star_ddl_path, "r", encoding="utf-8") as f:
        star_ddl = f.read()
    conn.executescript(star_ddl)
    conn.commit()

    cursor = conn.cursor()

    if clean_start:
        cursor.execute("DELETE FROM fact_earthquake_weather_events;")
        cursor.execute("DELETE FROM dim_alert_severity;")
        cursor.execute("DELETE FROM dim_weather_condition;")
        cursor.execute("DELETE FROM dim_source;")
        cursor.execute("DELETE FROM dim_location;")
        cursor.execute("DELETE FROM dim_time;")
        cursor.execute("DELETE FROM dim_date;")
        conn.commit()

    # Pre-load existing dimension surrogate keys for stable lookups
    cursor.execute("SELECT location_id, location_key FROM dim_location")
    existing_locations = dict(cursor.fetchall())

    cursor.execute("SELECT source_code, source_key FROM dim_source")
    existing_sources = dict(cursor.fetchall())

    cursor.execute("SELECT alert_level || '_' || magnitude_category || '_' || tsunami_hazard_level, severity_key FROM dim_alert_severity")
    existing_severities = dict(cursor.fetchall())

    # Query source 3NF data
    raw_query = """
    SELECT
        e.earthquake_id,
        e.source_code,
        s.network_name,
        e.location_id,
        l.place_description,
        l.latitude,
        l.longitude,
        l.elevation_m,
        e.event_time_utc,
        e.magnitude,
        e.depth_km,
        e.felt_reports,
        e.cdi,
        e.mmi,
        e.alert_level,
        e.tsunami_flag,
        e.significance,
        w.weather_code,
        w.temperature_2m_c,
        w.apparent_temperature_c,
        w.relative_humidity_pct,
        w.precipitation_mm,
        w.wind_speed_10m_kmh,
        w.surface_pressure_hpa
    FROM earthquakes e
    JOIN locations l ON e.location_id = l.location_id
    JOIN earthquake_sources s ON e.source_code = s.source_code
    LEFT JOIN weather_observations w ON e.earthquake_id = w.earthquake_id;
    """

    df = pd.read_sql_query(raw_query, conn)
    print(f"Loaded {len(df)} records from 3NF tables for Star Schema transformation.")

    # In-memory dimension tracking
    dim_date_records = {}
    dim_time_records = {}
    dim_location_records = {}
    dim_source_records = {}
    dim_weather_records = {}
    dim_severity_records = {}
    fact_records = []

    for idx, row in df.iterrows():
        # Parse timestamp
        dt = datetime.datetime.strptime(row["event_time_utc"], "%Y-%m-%d %H:%M:%S")

        # 1. Date Dimension
        date_key = int(dt.strftime("%Y%m%d"))
        if date_key not in dim_date_records:
            dim_date_records[date_key] = (
                date_key,
                dt.strftime("%Y-%m-%d"),
                dt.isoweekday(),
                dt.strftime("%A"),
                dt.day,
                dt.month,
                dt.strftime("%B"),
                (dt.month - 1) // 3 + 1,
                dt.year,
                1 if dt.isoweekday() in [6, 7] else 0
            )

        # 2. Time Dimension
        time_key = dt.hour * 100 + dt.minute
        if time_key not in dim_time_records:
            dim_time_records[time_key] = (
                time_key,
                dt.hour,
                dt.minute,
                get_time_of_day(dt.hour)
            )

        # 3. Location Dimension (Lookup existing or create deterministic surrogate key)
        loc_id = row["location_id"]
        loc_key = existing_locations.get(loc_id) or make_surrogate_key(loc_id, 10000000)
        existing_locations[loc_id] = loc_key
        if loc_id not in dim_location_records:
            dim_location_records[loc_id] = (
                loc_key,
                loc_id,
                row["place_description"],
                parse_country_or_state(row["place_description"]),
                float(row["latitude"]),
                float(row["longitude"]),
                get_latitude_band(float(row["latitude"])),
                row["elevation_m"],
                get_elevation_tier(row["elevation_m"])
            )

        # 4. Source Dimension (Lookup existing or create deterministic surrogate key)
        src_code = row["source_code"]
        src_key = existing_sources.get(src_code) or make_surrogate_key(src_code, 100000)
        existing_sources[src_code] = src_key
        if src_code not in dim_source_records:
            dim_source_records[src_code] = (
                src_key,
                src_code,
                row["network_name"],
                "US & Global Seismic Stations"
            )

        # 5. Weather Condition Dimension
        w_code = int(row["weather_code"]) if pd.notna(row["weather_code"]) else 0
        cond_name, precip_cat, sev_tier = get_weather_attributes(w_code)
        if w_code not in dim_weather_records:
            dim_weather_records[w_code] = (
                w_code,
                w_code,
                cond_name,
                precip_cat,
                sev_tier
            )

        # 6. Alert & Severity Dimension
        alert_lvl = str(row["alert_level"]).lower() if pd.notna(row["alert_level"]) else "none"
        mag_cat = get_magnitude_category(float(row["magnitude"]))
        tsunami_hazard = "Tsunami Warning Active" if row["tsunami_flag"] == 1 else "No Threat"
        sev_composite = f"{alert_lvl}_{mag_cat}_{tsunami_hazard}"
        sev_key = existing_severities.get(sev_composite) or make_surrogate_key(sev_composite, 100000)
        existing_severities[sev_composite] = sev_key
        if sev_key not in dim_severity_records:
            dim_severity_records[sev_key] = (
                sev_key,
                alert_lvl,
                mag_cat,
                tsunami_hazard
            )

        # 7. Fact Table Record
        fact_id = make_surrogate_key(row["earthquake_id"], 100000000)
        seismic_joules = calculate_seismic_energy(float(row["magnitude"]))
        fact_records.append((
            fact_id,
            row["earthquake_id"],
            date_key,
            time_key,
            loc_key,
            src_key,
            w_code,
            sev_key,
            float(row["magnitude"]),
            float(row["depth_km"]),
            int(row["significance"]),
            int(row["felt_reports"]) if pd.notna(row["felt_reports"]) else 0,
            float(row["cdi"]) if pd.notna(row["cdi"]) else None,
            float(row["mmi"]) if pd.notna(row["mmi"]) else None,
            int(row["tsunami_flag"]) if pd.notna(row["tsunami_flag"]) else 0,
            float(row["temperature_2m_c"]) if pd.notna(row["temperature_2m_c"]) else None,
            float(row["apparent_temperature_c"]) if pd.notna(row["apparent_temperature_c"]) else None,
            float(row["relative_humidity_pct"]) if pd.notna(row["relative_humidity_pct"]) else None,
            float(row["precipitation_mm"]) if pd.notna(row["precipitation_mm"]) else 0.0,
            float(row["wind_speed_10m_kmh"]) if pd.notna(row["wind_speed_10m_kmh"]) else None,
            float(row["surface_pressure_hpa"]) if pd.notna(row["surface_pressure_hpa"]) else None,
            seismic_joules
        ))

    # Upsert Dimensions
    cursor.executemany("""
        INSERT OR REPLACE INTO dim_date (
            date_key, full_date, day_of_week, day_name, day_of_month,
            month, month_name, quarter, year, is_weekend
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, list(dim_date_records.values()))

    cursor.executemany("""
        INSERT OR REPLACE INTO dim_time (
            time_key, hour_24, minute, time_of_day
        ) VALUES (?, ?, ?, ?)
    """, list(dim_time_records.values()))

    cursor.executemany("""
        INSERT OR REPLACE INTO dim_location (
            location_key, location_id, place_description, country_or_state,
            latitude, longitude, latitude_band, elevation_m, elevation_tier
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, list(dim_location_records.values()))

    cursor.executemany("""
        INSERT OR REPLACE INTO dim_source (
            source_key, source_code, network_name, operating_region
        ) VALUES (?, ?, ?, ?)
    """, list(dim_source_records.values()))

    cursor.executemany("""
        INSERT OR REPLACE INTO dim_weather_condition (
            weather_condition_key, weather_code, condition_name,
            precipitation_category, severity_tier
        ) VALUES (?, ?, ?, ?, ?)
    """, list(dim_weather_records.values()))

    cursor.executemany("""
        INSERT OR REPLACE INTO dim_alert_severity (
            severity_key, alert_level, magnitude_category, tsunami_hazard_level
        ) VALUES (?, ?, ?, ?)
    """, list(dim_severity_records.values()))

    # Upsert Fact
    cursor.executemany("""
        INSERT OR REPLACE INTO fact_earthquake_weather_events (
            event_fact_id, earthquake_id, date_key, time_key, location_key,
            source_key, weather_condition_key, severity_key, magnitude,
            depth_km, significance, felt_reports, cdi, mmi, tsunami_flag,
            temperature_2m_c, apparent_temperature_c, relative_humidity_pct,
            precipitation_mm, wind_speed_10m_kmh, surface_pressure_hpa,
            seismic_energy_joules
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, fact_records)

    conn.commit()
    print("Star Schema ETL Loaded Successfully:")
    print(f"  - dim_date: {len(dim_date_records)} rows")
    print(f"  - dim_time: {len(dim_time_records)} rows")
    print(f"  - dim_location: {len(dim_location_records)} rows")
    print(f"  - dim_source: {len(dim_source_records)} rows")
    print(f"  - dim_weather_condition: {len(dim_weather_records)} rows")
    print(f"  - dim_alert_severity: {len(dim_severity_records)} rows")
    print(f"  - fact_earthquake_weather_events: {len(fact_records)} rows")

    # Display Analytical Dashboard View
    print("\n" + "=" * 80)
    print("ANALYTICAL REPORT: REGIONAL SEISMIC & WEATHER SUMMARY (GOLD VIEW)")
    print("=" * 80)
    view_query = "SELECT * FROM v_regional_seismic_weather_summary ORDER BY total_events DESC LIMIT 10;"
    view_df = pd.read_sql_query(view_query, conn)
    print(view_df.to_string(index=False))

    print("\n" + "=" * 80)
    print("ANALYTICAL REPORT: HIGH SIGNIFICANCE / ALERT EVENTS (GOLD VIEW)")
    print("=" * 80)
    high_query = "SELECT * FROM v_high_significance_events LIMIT 10;"
    high_df = pd.read_sql_query(high_query, conn)
    if not high_df.empty:
        print(high_df.to_string(index=False))
    else:
        print("No extreme threshold events in current mini-batch.")
    print("=" * 80 + "\n")

    conn.close()


def main():
    parser = argparse.ArgumentParser(description="Transform normalized data into Star Schema.")
    parser.add_argument("--db-path", default="data/normalized_earthquakes.db", help="Path to SQLite database")
    parser.add_argument("--star-ddl", default="sql/create_star_schema.sql", help="Path to Star Schema DDL")
    parser.add_argument("--clean-start", action="store_true", help="Truncate star schema tables before running")
    args = parser.parse_args()

    run_transformations(args.db_path, args.star_ddl, clean_start=args.clean_start)


if __name__ == "__main__":
    main()
