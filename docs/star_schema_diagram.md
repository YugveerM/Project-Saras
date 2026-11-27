# Star Schema Dimensional Model - Earthquake & Weather Analytics

This document details the **Star Schema Dimensional Model** designed for high-performance analytical queries, business intelligence, and reporting over geospatial seismic and meteorological events.

---

## 1. Star Schema Architecture Diagram

```mermaid
erDiagram
    FACT_EARTHQUAKE_WEATHER_EVENTS }o--|| DIM_DATE : "occurs_on (date_key)"
    FACT_EARTHQUAKE_WEATHER_EVENTS }o--|| DIM_TIME : "occurs_at (time_key)"
    FACT_EARTHQUAKE_WEATHER_EVENTS }o--|| DIM_LOCATION : "located_in (location_key)"
    FACT_EARTHQUAKE_WEATHER_EVENTS }o--|| DIM_SOURCE : "reported_by (source_key)"
    FACT_EARTHQUAKE_WEATHER_EVENTS }o--|| DIM_WEATHER_CONDITION : "experienced (weather_condition_key)"
    FACT_EARTHQUAKE_WEATHER_EVENTS }o--|| DIM_ALERT_SEVERITY : "categorized_as (severity_key)"

    FACT_EARTHQUAKE_WEATHER_EVENTS {
        bigint event_fact_id PK "Surrogate Fact Key"
        string earthquake_id "Degenerate Dimension (USGS ID)"
        int date_key FK "References DIM_DATE (YYYYMMDD)"
        int time_key FK "References DIM_TIME (HHMM)"
        int location_key FK "References DIM_LOCATION"
        int source_key FK "References DIM_SOURCE"
        int weather_condition_key FK "References DIM_WEATHER_CONDITION"
        int severity_key FK "References DIM_ALERT_SEVERITY"
        decimal magnitude "Earthquake Magnitude"
        decimal depth_km "Depth of Hypocenter in km"
        int significance "USGS Significance Metric (0-1000)"
        int felt_reports "Citizen Felt Reports Count"
        decimal cdi "Community Decimal Intensity"
        decimal mmi "Modified Mercalli Intensity"
        int tsunami_flag "1 if warning issued, else 0"
        decimal temperature_2m_c "Surface Temperature (°C)"
        decimal apparent_temperature_c "Feels-like Temperature (°C)"
        decimal relative_humidity_pct "Relative Humidity (%)"
        decimal precipitation_mm "Precipitation (mm)"
        decimal wind_speed_10m_kmh "Wind Speed (km/h)"
        decimal surface_pressure_hpa "Atmospheric Pressure (hPa)"
        decimal seismic_energy_joules "Derived Energy: 10^(4.8 + 1.5 * M)"
    }

    DIM_DATE {
        int date_key PK "Date key (e.g. 20261127)"
        date full_date "ISO Date (YYYY-MM-DD)"
        int day_of_week "1 (Monday) to 7 (Sunday)"
        string day_name "Monday, Tuesday, etc."
        int day_of_month "1 to 31"
        int month "1 to 12"
        string month_name "January, February, etc."
        int quarter "1 to 4"
        int year "Calendar Year"
        int is_weekend "1 if Saturday/Sunday, else 0"
    }

    DIM_TIME {
        int time_key PK "Time key (HHMM, 0 to 2359)"
        int hour_24 "Hour of day (0-23)"
        int minute "Minute of hour (0-59)"
        string time_of_day "Night, Morning, Afternoon, Evening"
    }

    DIM_LOCATION {
        int location_key PK "Surrogate Key"
        string location_id "Natural Key (MD5 hash)"
        string place_description "Raw USGS place text"
        string country_or_state "Parsed jurisdiction (e.g., Alaska, CA)"
        decimal latitude "Latitude (-90 to +90)"
        decimal longitude "Longitude (-180 to +180)"
        string latitude_band "Polar, Temperate, Subtropical, Tropical"
        decimal elevation_m "Elevation above sea level"
        string elevation_tier "Lowland, Mid-elevation, Highland, Alpine"
    }

    DIM_SOURCE {
        int source_key PK "Surrogate Key"
        string source_code "Network code (e.g., ak, ci, us)"
        string network_name "Full agency name"
        string operating_region "Assigned geographic territory"
    }

    DIM_WEATHER_CONDITION {
        int weather_condition_key PK "Surrogate Key"
        int weather_code "WMO Standard Code (0-99)"
        string condition_name "e.g., Clear, Overcast, Fog, Rain"
        string precipitation_category "None, Rain, Snow, Thunderstorm"
        string severity_tier "Normal, Moderate, Severe"
    }

    DIM_ALERT_SEVERITY {
        int severity_key PK "Surrogate Key"
        string alert_level "green, yellow, orange, red, none"
        string magnitude_category "Micro, Minor, Light, Moderate, Strong, Major, Great"
        string tsunami_hazard_level "No Threat, Warning / Advisory Issued"
    }
```

---

## 2. Dimensional Design Specifications

### Grain of the Fact Table
- **One row per recorded seismic event** along with its correlated meteorological observation at the time and location of occurrence.

### Fact Table Classification
- **Transaction Fact Table**: Captures discrete events happening at a specific point in time and geospatial coordinates with additive and semi-additive numerical measurements.

### Measure Definitions
1. **Direct Measures**:
   - `magnitude`: Richter / Moment magnitude scale value.
   - `depth_km`: Hypocenter depth below surface.
   - `significance`: USGS automated scoring metric.
   - `felt_reports`: Volume of public user reports submitted.
   - `temperature_2m_c`, `precipitation_mm`, `wind_speed_10m_kmh`, `surface_pressure_hpa`.
2. **Derived Analytical Measure**:
   - `seismic_energy_joules`: Calculated via Gutenberg-Richter formula:
     $$\log_{10}(E) = 4.8 + 1.5 \times M \implies E = 10^{4.8 + 1.5 \times M}$$
     Allows analytical aggregation of total energy released across regions and time buckets.

---

## 3. Dimension Hierarchy & Drill-Down Paths

1. **Temporal Drill-Down**:
   - `Year` $\to$ `Quarter` $\to$ `Month` $\to$ `Date` $\to$ `Time of Day` $\to$ `Hour`
2. **Geographic Drill-Down**:
   - `Latitude Band` $\to$ `Country/State` $\to$ `Place Description` $\to$ Exact Lat/Lon
3. **Severity / Alert Drill-Down**:
   - `Alert Level` (e.g. Red, Yellow) $\to$ `Magnitude Category` (e.g. Major, Moderate) $\to$ `Tsunami Hazard Level`
4. **Meteorological Correlation**:
   - `Severity Tier` $\to$ `Precipitation Category` $\to$ `WMO Condition Name`
