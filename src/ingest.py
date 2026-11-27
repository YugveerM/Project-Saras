#!/usr/bin/env python3
"""
USGS Earthquake & Open-Meteo Weather API Ingestion Script
Track A - Geospatial Data Pipeline

Fetches live earthquake events from USGS and enriches each coordinate
with corresponding live local meteorological observations from Open-Meteo.
Implements exponential backoff, jitter, and rate-limit handling.
Saves raw nested JSON payloads into the landing zone.
"""

import argparse
import datetime
import json
import logging
import os
import random
import sys
import time
from typing import Any, Dict, List, Optional
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("ingest")

USGS_FEEDS = {
    "all_hour": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson",
    "all_day": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson",
    "all_week": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_week.geojson",
    "2.5_day": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/2.5_day.geojson",
    "significant_month": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/significant_month.geojson"
}

OPEN_METEO_BASE_URL = "https://api.open-meteo.com/v1/forecast"


class ResilientSession:
    """HTTP Session wrapper with exponential backoff, jitter, and rate-limit handling."""

    def __init__(self, max_retries: int = 5, base_delay: float = 1.0, max_delay: float = 30.0):
        self.session = requests.Session()
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay

        # Standard retry configuration for network transport issues
        retry_strategy = Retry(
            total=max_retries,
            backoff_factor=base_delay,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def get(self, url: str, params: Optional[Dict[str, Any]] = None, timeout: int = 15) -> requests.Response:
        """Execute GET request with manual jittered backoff on 429 and transient errors."""
        attempt = 0
        while attempt < self.max_retries:
            attempt += 1
            try:
                response = self.session.get(url, params=params, timeout=timeout)
                if response.status_code == 200:
                    return response

                if response.status_code == 429:
                    retry_after = response.headers.get("Retry-After")
                    sleep_duration = float(retry_after) if retry_after and retry_after.isdigit() else (
                        min(self.max_delay, (self.base_delay * (2 ** (attempt - 1)))) + random.uniform(0.1, 1.0)
                    )
                    logger.warning(
                        "Rate limit hit (429) for %s. Backing off for %.2f seconds (attempt %d/%d)...",
                        url, sleep_duration, attempt, self.max_retries
                    )
                    time.sleep(sleep_duration)
                    continue

                if response.status_code in [500, 502, 503, 504]:
                    sleep_duration = min(self.max_delay, (self.base_delay * (2 ** (attempt - 1)))) + random.uniform(0.1, 0.8)
                    logger.warning(
                        "Server error (%d) for %s. Retrying in %.2f seconds (attempt %d/%d)...",
                        response.status_code, url, sleep_duration, attempt, self.max_retries
                    )
                    time.sleep(sleep_duration)
                    continue

                response.raise_for_status()

            except (requests.ConnectionError, requests.Timeout) as e:
                sleep_duration = min(self.max_delay, (self.base_delay * (2 ** (attempt - 1)))) + random.uniform(0.1, 0.8)
                logger.warning(
                    "Network error (%s) contacting %s. Retrying in %.2f seconds (attempt %d/%d)...",
                    str(e), url, sleep_duration, attempt, self.max_retries
                )
                time.sleep(sleep_duration)

        raise RuntimeError(f"Failed to fetch {url} after {self.max_retries} attempts.")


def fetch_usgs_earthquakes(session: ResilientSession, feed_name: str = "all_hour") -> Dict[str, Any]:
    """Fetch live USGS earthquakes GeoJSON feed."""
    feed_url = USGS_FEEDS.get(feed_name, USGS_FEEDS["all_hour"])
    logger.info("Fetching USGS earthquake feed: %s (%s)", feed_name, feed_url)
    resp = session.get(feed_url)
    data = resp.json()
    feature_count = len(data.get("features", []))
    logger.info("Retrieved %d earthquake events from USGS.", feature_count)
    return data


def fetch_weather_for_coordinate(
    session: ResilientSession,
    latitude: float,
    longitude: float,
    request_delay: float = 0.1
) -> Optional[Dict[str, Any]]:
    """Fetch real-time weather metrics from Open-Meteo for given coordinates."""
    params = {
        "latitude": round(latitude, 4),
        "longitude": round(longitude, 4),
        "current": [
            "temperature_2m",
            "relative_humidity_2m",
            "apparent_temperature",
            "precipitation",
            "rain",
            "weather_code",
            "wind_speed_10m",
            "wind_direction_10m",
            "surface_pressure"
        ],
        "timezone": "UTC"
    }

    try:
        time.sleep(request_delay)  # polite rate pacing
        resp = session.get(OPEN_METEO_BASE_URL, params=params)
        return resp.json()
    except Exception as e:
        logger.error("Failed to fetch weather for (lat=%s, lon=%s): %s", latitude, longitude, str(e))
        return None


def run_ingestion(
    feed_name: str = "all_day",
    limit: Optional[int] = 20,
    output_dir: str = "landing_zone",
    request_delay: float = 0.1
) -> str:
    """Orchestrates API calls, enriches features with weather data, and saves to landing zone."""
    os.makedirs(output_dir, exist_ok=True)
    batch_timestamp = datetime.datetime.now(datetime.timezone.utc)
    batch_id = batch_timestamp.strftime("%Y%m%d_%H%M%S")

    logger.info("Starting ingestion batch: %s", batch_id)
    session = ResilientSession(max_retries=5, base_delay=1.0)

    # 1. Fetch USGS GeoJSON
    usgs_geojson = fetch_usgs_earthquakes(session, feed_name)
    raw_features = usgs_geojson.get("features", [])

    if limit and limit > 0:
        logger.info("Limiting processing to first %d features (out of %d)", limit, len(raw_features))
        selected_features = raw_features[:limit]
    else:
        selected_features = raw_features

    enriched_records = []
    weather_success_count = 0

    # 2. Iterate and enrich with Open-Meteo weather
    for idx, feat in enumerate(selected_features, 1):
        feat_id = feat.get("id")
        props = feat.get("properties", {})
        coords = feat.get("geometry", {}).get("coordinates", [None, None, None])
        lon, lat, depth = coords[0], coords[1], coords[2]

        weather_data = None
        if lat is not None and lon is not None:
            weather_data = fetch_weather_for_coordinate(session, lat, lon, request_delay=request_delay)
            if weather_data and "current" in weather_data:
                weather_success_count += 1

        record = {
            "ingestion_metadata": {
                "batch_id": batch_id,
                "ingested_at": batch_timestamp.isoformat(),
                "data_source_usgs": "USGS Earthquake Hazards Program",
                "data_source_weather": "Open-Meteo Weather Forecast API",
                "pipeline_track": "Track A - Earthquake & Weather Alerts (Geospatial)"
            },
            "earthquake": {
                "id": feat_id,
                "properties": props,
                "geometry": {
                    "type": feat.get("geometry", {}).get("type", "Point"),
                    "coordinates": {
                        "longitude": lon,
                        "latitude": lat,
                        "depth_km": depth
                    }
                }
            },
            "weather": weather_data
        }
        enriched_records.append(record)

        if idx % 10 == 0 or idx == len(selected_features):
            logger.info("Progress: %d/%d events enriched with weather.", idx, len(selected_features))

    # 3. Assemble complete landing payload
    landing_payload = {
        "metadata": {
            "batch_id": batch_id,
            "ingested_at_utc": batch_timestamp.isoformat(),
            "feed_source": feed_name,
            "total_earthquakes_found": len(raw_features),
            "processed_earthquakes_count": len(enriched_records),
            "weather_lookups_successful": weather_success_count
        },
        "records": enriched_records
    }

    # 4. Save to landing zone
    timestamped_file = os.path.join(output_dir, f"earthquake_weather_raw_{batch_id}.json")
    canonical_sample_file = os.path.join(output_dir, "sample_earthquake_weather_raw.json")

    with open(timestamped_file, "w", encoding="utf-8") as f:
        json.dump(landing_payload, f, indent=2)

    with open(canonical_sample_file, "w", encoding="utf-8") as f:
        json.dump(landing_payload, f, indent=2)

    logger.info("Batch %s saved to:", batch_id)
    logger.info("  1. %s", timestamped_file)
    logger.info("  2. %s (Canonical sample file)", canonical_sample_file)

    return canonical_sample_file


def main():
    parser = argparse.ArgumentParser(description="Ingest live earthquake and weather alerts.")
    parser.add_argument(
        "--feed",
        choices=list(USGS_FEEDS.keys()),
        default="all_day",
        help="USGS feed endpoint (default: all_day)"
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=25,
        help="Maximum records to enrich with weather (default: 25; 0 for all)"
    )
    parser.add_argument(
        "--output-dir",
        default="landing_zone",
        help="Directory to save raw JSON files (default: landing_zone)"
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.1,
        help="Delay in seconds between Open-Meteo API requests (default: 0.1s)"
    )

    args = parser.parse_args()
    limit = None if args.limit <= 0 else args.limit
    run_ingestion(feed_name=args.feed, limit=limit, output_dir=args.output_dir, request_delay=args.delay)


if __name__ == "__main__":
    main()
