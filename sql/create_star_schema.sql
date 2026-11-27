-- ============================================================================
-- SQL DDL: Star Schema Dimensional Model (Gold Layer)
-- Track A: Geospatial Earthquake & Weather Alerts Pipeline
-- ============================================================================

-- 1. Date Dimension
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY, -- Format: YYYYMMDD
    full_date DATE NOT NULL,
    day_of_week INTEGER NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    day_name VARCHAR(15) NOT NULL,
    day_of_month INTEGER NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    month INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name VARCHAR(15) NOT NULL,
    quarter INTEGER NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    year INTEGER NOT NULL,
    is_weekend INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

-- 2. Time Dimension
CREATE TABLE IF NOT EXISTS dim_time (
    time_key INTEGER PRIMARY KEY, -- Format: HHMM (e.g., 0930, 1445)
    hour_24 INTEGER NOT NULL CHECK (hour_24 BETWEEN 0 AND 23),
    minute INTEGER NOT NULL CHECK (minute BETWEEN 0 AND 59),
    time_of_day VARCHAR(20) NOT NULL -- 'Night', 'Morning', 'Afternoon', 'Evening'
);

-- 3. Location Dimension
CREATE TABLE IF NOT EXISTS dim_location (
    location_key INTEGER PRIMARY KEY,
    location_id VARCHAR(32) NOT NULL UNIQUE,
    place_description TEXT NOT NULL,
    country_or_state VARCHAR(100),
    latitude DECIMAL(9, 6) NOT NULL,
    longitude DECIMAL(9, 6) NOT NULL,
    latitude_band VARCHAR(30) NOT NULL, -- 'Polar', 'Temperate', 'Subtropical', 'Tropical'
    elevation_m DECIMAL(8, 2),
    elevation_tier VARCHAR(30) -- 'Lowland', 'Mid-elevation', 'Highland', 'Alpine'
);

-- 4. Source Reporting Network Dimension
CREATE TABLE IF NOT EXISTS dim_source (
    source_key INTEGER PRIMARY KEY,
    source_code VARCHAR(20) NOT NULL UNIQUE,
    network_name VARCHAR(150) NOT NULL,
    operating_region VARCHAR(100) NOT NULL
);

-- 5. Weather Condition Dimension
CREATE TABLE IF NOT EXISTS dim_weather_condition (
    weather_condition_key INTEGER PRIMARY KEY,
    weather_code INTEGER NOT NULL UNIQUE,
    condition_name VARCHAR(100) NOT NULL,
    precipitation_category VARCHAR(30) NOT NULL, -- 'None', 'Rain', 'Snow', 'Thunderstorm'
    severity_tier VARCHAR(20) NOT NULL -- 'Normal', 'Moderate', 'Severe'
);

-- 6. Alert & Severity Dimension
CREATE TABLE IF NOT EXISTS dim_alert_severity (
    severity_key INTEGER PRIMARY KEY,
    alert_level VARCHAR(20) NOT NULL, -- 'none', 'green', 'yellow', 'orange', 'red'
    magnitude_category VARCHAR(30) NOT NULL, -- 'Micro', 'Minor', 'Light', 'Moderate', 'Strong', 'Major', 'Great'
    tsunami_hazard_level VARCHAR(40) NOT NULL -- 'No Threat', 'Tsunami Warning Active'
);

-- 7. Fact Table: Earthquake & Weather Observations
CREATE TABLE IF NOT EXISTS fact_earthquake_weather_events (
    event_fact_id INTEGER PRIMARY KEY,
    earthquake_id VARCHAR(50) NOT NULL, -- Degenerate Dimension
    date_key INTEGER NOT NULL,
    time_key INTEGER NOT NULL,
    location_key INTEGER NOT NULL,
    source_key INTEGER NOT NULL,
    weather_condition_key INTEGER NOT NULL,
    severity_key INTEGER NOT NULL,
    magnitude DECIMAL(4, 2) NOT NULL,
    depth_km DECIMAL(8, 3) NOT NULL,
    significance INTEGER NOT NULL,
    felt_reports INTEGER DEFAULT 0,
    cdi DECIMAL(4, 2),
    mmi DECIMAL(4, 2),
    tsunami_flag INTEGER DEFAULT 0,
    temperature_2m_c DECIMAL(5, 2),
    apparent_temperature_c DECIMAL(5, 2),
    relative_humidity_pct DECIMAL(5, 2),
    precipitation_mm DECIMAL(6, 2) DEFAULT 0.0,
    wind_speed_10m_kmh DECIMAL(6, 2),
    surface_pressure_hpa DECIMAL(7, 2),
    seismic_energy_joules DECIMAL(24, 4), -- 10^(4.8 + 1.5 * M)
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (time_key) REFERENCES dim_time(time_key),
    FOREIGN KEY (location_key) REFERENCES dim_location(location_key),
    FOREIGN KEY (source_key) REFERENCES dim_source(source_key),
    FOREIGN KEY (weather_condition_key) REFERENCES dim_weather_condition(weather_condition_key),
    FOREIGN KEY (severity_key) REFERENCES dim_alert_severity(severity_key)
);

-- Indexes for Star Schema Fast Join Performance
CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_earthquake_weather_events(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_location ON fact_earthquake_weather_events(location_key);
CREATE INDEX IF NOT EXISTS idx_fact_severity ON fact_earthquake_weather_events(severity_key);
CREATE INDEX IF NOT EXISTS idx_fact_weather ON fact_earthquake_weather_events(weather_condition_key);

-- ============================================================================
-- Analytical Views for Dashboards and Reporting
-- ============================================================================

-- View 1: Regional Seismic Activity and Weather Overview
CREATE VIEW IF NOT EXISTS v_regional_seismic_weather_summary AS
SELECT
    l.country_or_state AS region,
    d.year,
    d.month_name,
    COUNT(f.event_fact_id) AS total_events,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude,
    ROUND(MAX(f.magnitude), 2) AS max_magnitude,
    ROUND(AVG(f.depth_km), 2) AS avg_depth_km,
    ROUND(AVG(f.temperature_2m_c), 1) AS avg_temperature_c,
    ROUND(AVG(f.wind_speed_10m_kmh), 1) AS avg_wind_speed_kmh,
    SUM(f.tsunami_flag) AS total_tsunami_alerts
FROM fact_earthquake_weather_events f
JOIN dim_location l ON f.location_key = l.location_key
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY l.country_or_state, d.year, d.month_name;

-- View 2: High Significance Alerts & Extreme Weather Cross-Section
CREATE VIEW IF NOT EXISTS v_high_significance_events AS
SELECT
    f.earthquake_id,
    d.full_date,
    t.hour_24 || ':' || SUBSTR('0' || t.minute, -2) AS time_utc,
    l.place_description,
    s.magnitude_category,
    f.magnitude,
    f.significance,
    w.condition_name AS weather_condition,
    f.temperature_2m_c,
    f.wind_speed_10m_kmh,
    s.tsunami_hazard_level
FROM fact_earthquake_weather_events f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_time t ON f.time_key = t.time_key
JOIN dim_location l ON f.location_key = l.location_key
JOIN dim_alert_severity s ON f.severity_key = s.severity_key
JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
WHERE f.significance >= 100 OR f.magnitude >= 2.5
ORDER BY f.significance DESC;
