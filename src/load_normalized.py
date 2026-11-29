#!/usr/bin/env python3
"""
Normalized (3NF) Database Loader
Track A - Geospatial Earthquake & Weather Alerts Pipeline

Parses raw nested JSON files from the landing zone and populates
the 3NF relational schema with deterministic keys, referential integrity,
and conflict-aware upsert logic.
"""

import argparse
import datetime
import glob
import hashlib
import json
import logging
import os
import sqlite3
import sys
from typing import Any, Dict, List, Optional, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("load_normalized")


def generate_location_id(lat: float, lon: float) -> str:
    """Generate deterministic MD5 hash based on rounded lat and lon coordinates."""
    key = f"{round(lat, 4):.4f},{round(lon, 4):.4f}"
    return hashlib.md5(key.encode("utf-8")).hexdigest()[:16]


def generate_observation_id(earthquake_id: str, observation_time: str) -> str:
    """Generate deterministic observation identifier."""
    key = f"{earthquake_id}_{observation_time}"
    return hashlib.md5(key.encode("utf-8")).hexdigest()[:24]


def epoch_to_iso(epoch_ms: Optional[int]) -> Optional[str]:
    """Convert Unix epoch timestamp (ms) to ISO-8601 UTC string."""
    if epoch_ms is None:
        return None
    try:
        dt = datetime.datetime.fromtimestamp(epoch_ms / 1000.0, tz=datetime.timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def init_database(db_path: str, ddl_path: str) -> sqlite3.Connection:
    """Initializes SQLite database using the create_tables.sql DDL script."""
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")

    if not os.path.exists(ddl_path):
        raise FileNotFoundError(f"DDL script not found at {ddl_path}")

    with open(ddl_path, "r", encoding="utf-8") as f:
        ddl_script = f.read()

    # SQLite doesn't natively support CHECK or standard procedural clauses in all batch blocks;
    # execute script cleanly:
    conn.executescript(ddl_script)
    conn.commit()
    logger.info("Initialized relational database at %s using %s", db_path, ddl_path)
    return conn


def get_latest_landing_file(landing_zone_dir: str) -> str:
    """Finds the most recent raw JSON file in the landing zone."""
    patterns = [
        os.path.join(landing_zone_dir, "earthquake_weather_raw_*.json"),
        os.path.join(landing_zone_dir, "sample_earthquake_weather_raw.json")
    ]
    files = []
    for pattern in patterns:
        files.extend(glob.glob(pattern))

    if not files:
        raise FileNotFoundError(f"No JSON landing files found in {landing_zone_dir}")

    # Return newest file
    files.sort(key=os.path.getmtime, reverse=True)
    return files[0]


def load_raw_json(file_path: str) -> Dict[str, Any]:
    """Load JSON file from landing zone."""
    with open(file_path, "r", encoding="utf-8") as f:
        return json.load(f)


def load_records_to_3nf(conn: sqlite3.Connection, data: Dict[str, Any]) -> Dict[str, int]:
    """Parses records and executes normalized inserts/upserts."""
    records = data.get("records", [])
    logger.info("Processing %d records into 3NF normalized tables...", len(records))

    locations_loaded = 0
    earthquakes_upserted = 0
    weather_loaded = 0
    sources_registered = 0

    cursor = conn.cursor()

    for item in records:
        eq = item.get("earthquake", {})
        props = eq.get("properties", {})
        geometry = eq.get("geometry", {})
        coords = geometry.get("coordinates", {})
        weather = item.get("weather", {})

        lon = coords.get("longitude")
        lat = coords.get("latitude")
        depth = coords.get("depth_km")

        if lat is None or lon is None:
            continue

        eq_id = eq.get("id")
        if not eq_id:
            continue

        # 1. Ensure source network exists in earthquake_sources
        source_code = props.get("net", "us")
        cursor.execute("SELECT 1 FROM earthquake_sources WHERE source_code = ?", (source_code,))
        if not cursor.fetchone():
            cursor.execute(
                "INSERT INTO earthquake_sources (source_code, network_name, country) VALUES (?, ?, ?)",
                (source_code, f"Network {source_code.upper()}", "International")
            )
            sources_registered += 1

        # 2. Locations table (Idempotent by location_id hash)
        location_id = generate_location_id(lat, lon)
        place_desc = props.get("place") or f"Coordinates ({lat:.2f}, {lon:.2f})"
        elevation_m = weather.get("elevation") if weather else None
        tz_name = weather.get("timezone", "UTC") if weather else "UTC"

        cursor.execute("""
            INSERT OR IGNORE INTO locations (
                location_id, place_description, latitude, longitude, elevation_m, timezone
            ) VALUES (?, ?, ?, ?, ?, ?)
        """, (location_id, place_desc, lat, lon, elevation_m, tz_name))
        if cursor.rowcount > 0:
            locations_loaded += 1

        # 3. Earthquakes table (Conflict-aware Upsert)
        event_time_epoch = props.get("time")
        event_time_utc = epoch_to_iso(event_time_epoch)
        updated_epoch = props.get("updated") or event_time_epoch
        updated_utc = epoch_to_iso(updated_epoch)

        cursor.execute("""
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
            WHERE excluded.updated_time_epoch_ms >= earthquakes.updated_time_epoch_ms
        """, (
            eq_id,
            location_id,
            source_code,
            event_time_epoch or 0,
            event_time_utc or datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            updated_epoch or 0,
            updated_utc or datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            props.get("mag") or 0.0,
            props.get("magType"),
            depth or 0.0,
            props.get("felt") or 0,
            props.get("cdi"),
            props.get("mmi"),
            props.get("alert"),
            props.get("tsunami") or 0,
            props.get("sig") or 0,
            props.get("status") or "automatic",
            props.get("type") or "earthquake",
            props.get("url")
        ))
        earthquakes_upserted += 1

        # 4. Weather Observations table (Idempotent by observation_id hash)
        if weather and "current" in weather:
            curr = weather["current"]
            obs_time = curr.get("time") or event_time_utc
            obs_id = generate_observation_id(eq_id, obs_time)
            wmo_code = curr.get("weather_code")

            cursor.execute("""
                INSERT OR IGNORE INTO weather_observations (
                    observation_id, earthquake_id, location_id, weather_code,
                    observation_time_utc, temperature_2m_c, apparent_temperature_c,
                    relative_humidity_pct, precipitation_mm, rain_mm,
                    wind_speed_10m_kmh, wind_direction_10m_deg, surface_pressure_hpa
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                obs_id,
                eq_id,
                location_id,
                wmo_code,
                obs_time,
                curr.get("temperature_2m"),
                curr.get("apparent_temperature"),
                curr.get("relative_humidity_2m"),
                curr.get("precipitation") or 0.0,
                curr.get("rain") or 0.0,
                curr.get("wind_speed_10m"),
                curr.get("wind_direction_10m"),
                curr.get("surface_pressure")
            ))
            if cursor.rowcount > 0:
                weather_loaded += 1

    conn.commit()
    stats = {
        "sources_registered": sources_registered,
        "locations_loaded": locations_loaded,
        "earthquakes_upserted": earthquakes_upserted,
        "weather_loaded": weather_loaded
    }
    logger.info("3NF Loading Completed Successfully: %s", stats)
    return stats


def verify_tables(conn: sqlite3.Connection):
    """Prints verification summary and sample rows from the 3NF tables."""
    cursor = conn.cursor()
    tables = ["earthquake_sources", "locations", "earthquakes", "weather_observations", "wmo_weather_codes"]

    print("\n" + "=" * 70)
    print("3NF NORMALIZED DATABASE VERIFICATION SUMMARY")
    print("=" * 70)

    for tbl in tables:
        cursor.execute(f"SELECT COUNT(*) FROM {tbl}")
        count = cursor.fetchone()[0]
        print(f"Table: {tbl:<25} Row Count: {count}")

    print("\nSample Earthquakes with Correlated Weather (Joined 3NF View):")
    print("-" * 70)
    query = """
    SELECT
        e.earthquake_id,
        e.magnitude,
        e.depth_km,
        l.place_description,
        w.temperature_2m_c,
        c.condition_name,
        w.wind_speed_10m_kmh
    FROM earthquakes e
    JOIN locations l ON e.location_id = l.location_id
    LEFT JOIN weather_observations w ON e.earthquake_id = w.earthquake_id
    LEFT JOIN wmo_weather_codes c ON w.weather_code = c.weather_code
    ORDER BY e.event_time_utc DESC
    LIMIT 5;
    """
    cursor.execute(query)
    rows = cursor.fetchall()
    headers = ["ID", "Mag", "Depth(km)", "Location", "Temp(°C)", "Weather", "Wind(km/h)"]
    print(f"{headers[0]:<14} {headers[1]:<6} {headers[2]:<10} {headers[3]:<30} {headers[4]:<10} {headers[5]:<18} {headers[6]:<10}")
    print("-" * 105)
    for r in rows:
        place = (r[3][:28] + "..") if len(r[3]) > 30 else r[3]
        temp = f"{r[4]:.1f}" if r[4] is not None else "N/A"
        cond = str(r[5]) if r[5] is not None else "N/A"
        wind = f"{r[6]:.1f}" if r[6] is not None else "N/A"
        print(f"{str(r[0]):<14} {float(r[1]):<6.1f} {float(r[2]):<10.2f} {place:<30} {temp:<10} {cond:<18} {wind:<10}")
    print("=" * 70 + "\n")


def main():
    parser = argparse.ArgumentParser(description="Load landing zone raw JSON into 3NF normalized tables.")
    parser.add_argument("--db-path", default="data/normalized_earthquakes.db", help="SQLite database output path")
    parser.add_argument("--ddl-path", default="sql/create_tables.sql", help="Path to create_tables.sql DDL")
    parser.add_argument("--landing-file", default=None, help="Specific JSON file to load (default: latest in landing_zone)")
    args = parser.parse_args()

    landing_file = args.landing_file or get_latest_landing_file("landing_zone")
    logger.info("Loading landing file: %s", landing_file)

    conn = init_database(args.db_path, args.ddl_path)
    data = load_raw_json(landing_file)
    load_records_to_3nf(conn, data)
    verify_tables(conn)
    conn.close()


if __name__ == "__main__":
    main()
