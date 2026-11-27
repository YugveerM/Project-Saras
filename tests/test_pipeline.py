"""
Automated Test Suite
Track A - Geospatial Earthquake & Weather Alerts Pipeline
Tests ingestion data structures, 3NF loading, deduplication, and Star Schema transformations.
"""

import hashlib
import json
import os
import sqlite3
import sys
import unittest

from src.ingest import ResilientSession
from src.load_normalized import (
    generate_location_id,
    generate_observation_id,
    init_database,
    load_records_to_3nf,
    epoch_to_iso
)
from src.transform_star import (
    calculate_seismic_energy,
    get_elevation_tier,
    get_latitude_band,
    get_magnitude_category,
    get_time_of_day,
    get_weather_attributes,
    parse_country_or_state,
    run_transformations
)


class TestEarthquakeWeatherPipeline(unittest.TestCase):

    def setUp(self):
        self.test_db = "data/test_normalized.db"
        self.ddl_path = "sql/create_tables.sql"
        self.star_ddl_path = "sql/create_star_schema.sql"

        # Mock payload
        self.mock_payload = {
            "metadata": {
                "batch_id": "test_batch_001",
                "ingested_at_utc": "2026-11-27T12:00:00+00:00"
            },
            "records": [
                {
                    "ingestion_metadata": {"batch_id": "test_batch_001"},
                    "earthquake": {
                        "id": "mock_eq_001",
                        "properties": {
                            "mag": 5.4,
                            "place": "12 km SE of Ridgecrest, CA",
                            "time": 1795777200000,
                            "updated": 1795777800000,
                            "felt": 120,
                            "cdi": 4.5,
                            "mmi": 5.2,
                            "alert": "green",
                            "status": "reviewed",
                            "tsunami": 0,
                            "sig": 450,
                            "net": "ci",
                            "code": "3845721",
                            "magType": "mw",
                            "type": "earthquake",
                            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/mock_eq_001"
                        },
                        "geometry": {
                            "type": "Point",
                            "coordinates": {
                                "longitude": -117.6543,
                                "latitude": 35.6789,
                                "depth_km": 8.25
                            }
                        }
                    },
                    "weather": {
                        "elevation": 680.0,
                        "timezone": "UTC",
                        "current": {
                            "time": "2026-11-27T12:00",
                            "temperature_2m": 16.5,
                            "apparent_temperature": 15.2,
                            "relative_humidity_2m": 42,
                            "precipitation": 0.0,
                            "rain": 0.0,
                            "weather_code": 1,
                            "wind_speed_10m": 8.5,
                            "wind_direction_10m": 210,
                            "surface_pressure": 940.2
                        }
                    }
                }
            ]
        }

    def tearDown(self):
        if os.path.exists(self.test_db):
            os.remove(self.test_db)

    def test_key_generation(self):
        """Verify deterministic hash key generation for locations and observations."""
        loc_id1 = generate_location_id(35.678912, -117.654321)
        loc_id2 = generate_location_id(35.678949, -117.654349)
        # Should match when rounded to 4 decimals
        self.assertEqual(loc_id1, loc_id2)

        obs_id = generate_observation_id("eq123", "2026-11-27T12:00")
        self.assertTrue(len(obs_id) > 10)

    def test_epoch_conversion(self):
        """Verify epoch timestamp converter."""
        iso_str = epoch_to_iso(1795777200000)
        self.assertIn("2026", iso_str)

    def test_3nf_database_initialization_and_loading(self):
        """Test database table creation and normalized data insertion."""
        conn = init_database(self.test_db, self.ddl_path)
        stats = load_records_to_3nf(conn, self.mock_payload)

        self.assertEqual(stats["earthquakes_upserted"], 1)
        self.assertEqual(stats["locations_loaded"], 1)
        self.assertEqual(stats["weather_loaded"], 1)

        cursor = conn.cursor()
        cursor.execute("SELECT magnitude, alert_level FROM earthquakes WHERE earthquake_id = 'mock_eq_001'")
        row = cursor.fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(row[0], 5.4)
        self.assertEqual(row[1], "green")
        conn.close()

    def test_deduplication_upsert_logic(self):
        """Test that updating an earthquake with a newer timestamp updates fields without creating duplicates."""
        conn = init_database(self.test_db, self.ddl_path)
        load_records_to_3nf(conn, self.mock_payload)

        # Create updated payload with higher magnitude and newer updated timestamp
        updated_payload = json.loads(json.dumps(self.mock_payload))
        updated_payload["records"][0]["earthquake"]["properties"]["mag"] = 5.6
        updated_payload["records"][0]["earthquake"]["properties"]["updated"] = 1795778000000

        load_records_to_3nf(conn, updated_payload)

        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*), magnitude FROM earthquakes WHERE earthquake_id = 'mock_eq_001'")
        count, mag = cursor.fetchone()
        self.assertEqual(count, 1)  # No duplicate rows
        self.assertEqual(mag, 5.6)  # Updated to latest magnitude
        conn.close()

    def test_dimensional_transformation_helpers(self):
        """Verify analytical helper functions."""
        self.assertEqual(get_latitude_band(72.0), "Polar")
        self.assertEqual(get_latitude_band(38.0), "Temperate")
        self.assertEqual(get_latitude_band(12.0), "Tropical")

        self.assertEqual(get_magnitude_category(1.2), "Micro (<2.0)")
        self.assertEqual(get_magnitude_category(5.4), "Moderate (5.0-5.9)")
        self.assertEqual(get_magnitude_category(8.1), "Great (8.0+)")

        self.assertEqual(parse_country_or_state("12 km SE of Ridgecrest, CA"), "CA")
        self.assertEqual(parse_country_or_state("86 km NW of Karluk, Alaska"), "Alaska")

        # Seismic energy: 10^(4.8 + 1.5 * 5.0) = 10^12.3 ≈ 1.995 * 10^12 Joules
        energy = calculate_seismic_energy(5.0)
        self.assertTrue(energy > 1e12)

    def test_star_schema_execution(self):
        """Test complete 3NF -> Star Schema ETL pipeline run."""
        conn = init_database(self.test_db, self.ddl_path)
        load_records_to_3nf(conn, self.mock_payload)
        conn.close()

        # Run star schema transformation
        run_transformations(self.test_db, self.star_ddl_path)

        conn = sqlite3.connect(self.test_db)
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM fact_earthquake_weather_events")
        fact_count = cursor.fetchone()[0]
        self.assertEqual(fact_count, 1)

        cursor.execute("SELECT COUNT(*) FROM dim_location")
        loc_count = cursor.fetchone()[0]
        self.assertEqual(loc_count, 1)
        conn.close()


if __name__ == "__main__":
    unittest.main()
