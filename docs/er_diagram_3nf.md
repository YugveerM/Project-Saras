# Normalized Relational Schema (3NF) - Earthquake & Weather Data

This document specifies the **Third Normal Form (3NF)** relational database design for the **Track A: Earthquake & Weather Alerts (Geospatial Data)** pipeline.

---

## 1. Schema Entity-Relationship (ER) Diagram

```mermaid
erDiagram
    EARTHQUAKE_SOURCES ||--o{ EARTHQUAKES : "reports"
    LOCATIONS ||--o{ EARTHQUAKES : "occurs_at"
    LOCATIONS ||--o{ WEATHER_OBSERVATIONS : "measured_at"
    EARTHQUAKES ||--o{ WEATHER_OBSERVATIONS : "correlated_with"
    WMO_WEATHER_CODES ||--o{ WEATHER_OBSERVATIONS : "classifies"

    EARTHQUAKE_SOURCES {
        string source_code PK "e.g., ak, ci, nc, us"
        string network_name "Full seismic agency name"
        string country "Operating country/region"
    }

    LOCATIONS {
        string location_id PK "MD5 hash of rounded lat & lon"
        string place_description "USGS geographic description"
        decimal latitude "Latitude (-90 to +90)"
        decimal longitude "Longitude (-180 to +180)"
        decimal elevation_m "Elevation above sea level in meters"
        string timezone "Timezone identifier (e.g., UTC)"
    }

    EARTHQUAKES {
        string earthquake_id PK "USGS unique event ID"
        string location_id FK "References LOCATIONS"
        string source_code FK "References EARTHQUAKE_SOURCES"
        bigint event_time_epoch_ms "Event Unix epoch time (ms)"
        timestamp event_time_utc "UTC Timestamp of seismic event"
        bigint updated_time_epoch_ms "Last update Unix epoch (ms)"
        timestamp updated_time_utc "UTC Timestamp of last update"
        decimal magnitude "Event magnitude"
        string magnitude_type "e.g., ml, md, mw"
        decimal depth_km "Hypocenter depth in km"
        int felt_reports "Number of citizen reports"
        decimal cdi "Community Decimal Intensity"
        decimal mmi "Modified Mercalli Intensity"
        string alert_level "USGS alert: green, yellow, orange, red"
        int tsunami_flag "1 if tsunami warning issued, 0 otherwise"
        int significance "USGS significance score (0-1000)"
        string status "Status: automatic or reviewed"
        string event_type "e.g., earthquake, quarry blast"
        string usgs_url "Link to official USGS event page"
    }

    WMO_WEATHER_CODES {
        int weather_code PK "WMO standard code (0-99)"
        string condition_name "Short description (e.g., Clear sky)"
        string severity_level "Severity tier: Normal, Moderate, Severe"
    }

    WEATHER_OBSERVATIONS {
        string observation_id PK "Hash of earthquake_id + observation_time"
        string earthquake_id FK "References EARTHQUAKES"
        string location_id FK "References LOCATIONS"
        int weather_code FK "References WMO_WEATHER_CODES"
        timestamp observation_time_utc "Observation timestamp (UTC)"
        decimal temperature_2m_c "Temperature at 2m in Celsius"
        decimal apparent_temperature_c "Feels-like temperature in Celsius"
        decimal relative_humidity_pct "Relative humidity percentage"
        decimal precipitation_mm "Total precipitation in mm"
        decimal rain_mm "Rainfall in mm"
        decimal wind_speed_10m_kmh "Wind speed at 10m in km/h"
        decimal wind_direction_10m_deg "Wind direction in degrees"
        decimal surface_pressure_hpa "Atmospheric pressure at surface"
    }
```

---

## 2. Normalization Analysis (1NF to 3NF)

### First Normal Form (1NF)
- **Atomic Values**: Every attribute contains only atomic (scalar) values. The nested JSON arrays `coordinates: [lon, lat, depth]` are split into distinct relational columns: `longitude`, `latitude`, and `depth_km`.
- **Primary Keys**: Every entity table defines a unique Primary Key (`source_code`, `location_id`, `earthquake_id`, `weather_code`, `observation_id`).
- **No Repeating Groups**: Weather measurements and seismic events have fixed, defined attribute sets rather than variable lists.

### Second Normal Form (2NF)
- Meets all 1NF requirements.
- **No Partial Key Dependencies**: In tables with single-column primary keys (all tables here), every non-key attribute is fully functionally dependent on the entire primary key.

### Third Normal Form (3NF)
- Meets all 2NF requirements.
- **No Transitive Dependencies**: Non-key attributes depend **only** on candidate keys:
  - In `earthquakes`, seismic properties (magnitude, depth, alert level) depend directly on `earthquake_id`. Geospatial coordinates and location text are decoupled into `locations`, preventing redundancy when multiple seismic events occur in the same vicinity.
  - In `weather_observations`, meteorological metrics depend on the observation event (`observation_id`), while descriptive weather classification text (e.g., "Dense Fog") is decoupled into `wmo_weather_codes`.
  - In `earthquakes`, network agency details depend on `source_code`, isolated into `earthquake_sources`.

---

## 3. Data Integrity & Constraints

1. **Foreign Key Enforcement**: `earthquakes` references `locations` and `earthquake_sources`; `weather_observations` references `earthquakes`, `locations`, and `wmo_weather_codes`.
2. **Temporal Integrity**: `updated_time_utc >= event_time_utc`.
3. **Range Checks**:
   - `latitude BETWEEN -90.0 AND 90.0`
   - `longitude BETWEEN -180.0 AND 180.0`
   - `tsunami_flag IN (0, 1)`
   - `relative_humidity_pct BETWEEN 0 AND 100`
