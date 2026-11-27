-- ============================================================================
-- SQL DDL: Normalized Relational Schema (3NF)
-- Track A: Geospatial Earthquake & Weather Alerts Pipeline
-- Target: ANSI SQL / SQLite / DuckDB / Databricks SQL
-- ============================================================================

-- 1. Reference Table: Earthquake Reporting Networks / Sources
CREATE TABLE IF NOT EXISTS earthquake_sources (
    source_code VARCHAR(20) PRIMARY KEY,
    network_name VARCHAR(150) NOT NULL,
    country VARCHAR(100) DEFAULT 'International'
);

-- 2. Reference Table: WMO Weather Interpretation Codes
CREATE TABLE IF NOT EXISTS wmo_weather_codes (
    weather_code INTEGER PRIMARY KEY,
    condition_name VARCHAR(100) NOT NULL,
    severity_level VARCHAR(20) NOT NULL CHECK (severity_level IN ('Normal', 'Moderate', 'Severe'))
);

-- 3. Dimension/Entity: Distinct Geographic Locations
CREATE TABLE IF NOT EXISTS locations (
    location_id VARCHAR(32) PRIMARY KEY, -- Deterministic MD5 hash of rounded lat & lon
    place_description TEXT NOT NULL,
    latitude DECIMAL(9, 6) NOT NULL CHECK (latitude BETWEEN -90.0 AND 90.0),
    longitude DECIMAL(9, 6) NOT NULL CHECK (longitude BETWEEN -180.0 AND 180.0),
    elevation_m DECIMAL(8, 2),
    timezone VARCHAR(50) DEFAULT 'UTC',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 4. Core Entity: Earthquake Events
CREATE TABLE IF NOT EXISTS earthquakes (
    earthquake_id VARCHAR(50) PRIMARY KEY,
    location_id VARCHAR(32) NOT NULL,
    source_code VARCHAR(20) NOT NULL,
    event_time_epoch_ms BIGINT NOT NULL,
    event_time_utc TIMESTAMP NOT NULL,
    updated_time_epoch_ms BIGINT NOT NULL,
    updated_time_utc TIMESTAMP NOT NULL,
    magnitude DECIMAL(4, 2) NOT NULL,
    magnitude_type VARCHAR(10),
    depth_km DECIMAL(8, 3) NOT NULL,
    felt_reports INTEGER DEFAULT 0,
    cdi DECIMAL(4, 2),
    mmi DECIMAL(4, 2),
    alert_level VARCHAR(10),
    tsunami_flag INTEGER NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    significance INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(20) DEFAULT 'automatic',
    event_type VARCHAR(30) DEFAULT 'earthquake',
    usgs_url TEXT,
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (location_id) REFERENCES locations(location_id),
    FOREIGN KEY (source_code) REFERENCES earthquake_sources(source_code)
);

-- 5. Child Entity: Weather Observations at Earthquake Site
CREATE TABLE IF NOT EXISTS weather_observations (
    observation_id VARCHAR(64) PRIMARY KEY,
    earthquake_id VARCHAR(50) NOT NULL,
    location_id VARCHAR(32) NOT NULL,
    weather_code INTEGER,
    observation_time_utc TIMESTAMP NOT NULL,
    temperature_2m_c DECIMAL(5, 2),
    apparent_temperature_c DECIMAL(5, 2),
    relative_humidity_pct DECIMAL(5, 2) CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm DECIMAL(6, 2) DEFAULT 0.0,
    rain_mm DECIMAL(6, 2) DEFAULT 0.0,
    wind_speed_10m_kmh DECIMAL(6, 2),
    wind_direction_10m_deg DECIMAL(5, 2),
    surface_pressure_hpa DECIMAL(7, 2),
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (earthquake_id) REFERENCES earthquakes(earthquake_id),
    FOREIGN KEY (location_id) REFERENCES locations(location_id),
    FOREIGN KEY (weather_code) REFERENCES wmo_weather_codes(weather_code)
);

-- Seed WMO Standard Weather Code Descriptions
INSERT OR IGNORE INTO wmo_weather_codes (weather_code, condition_name, severity_level) VALUES
(0, 'Clear sky', 'Normal'),
(1, 'Mainly clear', 'Normal'),
(2, 'Partly cloudy', 'Normal'),
(3, 'Overcast', 'Normal'),
(45, 'Fog', 'Moderate'),
(48, 'Depositing rime fog', 'Moderate'),
(51, 'Light drizzle', 'Normal'),
(53, 'Moderate drizzle', 'Moderate'),
(55, 'Dense drizzle', 'Moderate'),
(61, 'Slight rain', 'Normal'),
(63, 'Moderate rain', 'Moderate'),
(65, 'Heavy rain', 'Severe'),
(71, 'Slight snow fall', 'Moderate'),
(73, 'Moderate snow fall', 'Moderate'),
(75, 'Heavy snow fall', 'Severe'),
(77, 'Snow grains', 'Moderate'),
(80, 'Slight rain showers', 'Normal'),
(81, 'Moderate rain showers', 'Moderate'),
(82, 'Violent rain showers', 'Severe'),
(85, 'Slight snow showers', 'Moderate'),
(86, 'Heavy snow showers', 'Severe'),
(95, 'Thunderstorm', 'Severe'),
(96, 'Thunderstorm with slight hail', 'Severe'),
(99, 'Thunderstorm with heavy hail', 'Severe');

-- Pre-seed common earthquake seismic reporting network codes
INSERT OR IGNORE INTO earthquake_sources (source_code, network_name, country) VALUES
('us', 'USGS National Earthquake Information Center (NEIC)', 'United States'),
('ak', 'Alaska Earthquake Center', 'United States - Alaska'),
('ci', 'California Institute of Technology (Caltech/SCEDC)', 'United States - SoCal'),
('nc', 'USGS Northern California Seismic Network', 'United States - NorCal'),
('nn', 'Nevada Seismological Laboratory', 'United States - Nevada'),
('hv', 'Hawaiian Volcano Observatory', 'United States - Hawaii'),
('pr', 'Puerto Rico Seismic Network', 'Puerto Rico / Caribbean'),
('uu', 'University of Utah Seismograph Stations', 'United States - Intermountain West'),
('uw', 'Pacific Northwest Seismic Network', 'United States - PNW'),
('mb', 'Montana Regional Seismic Network', 'United States - Montana'),
('tx', 'Texas Seismological Network (TexNet)', 'United States - Texas');

-- Indexes for Query Performance
CREATE INDEX IF NOT EXISTS idx_eq_event_time ON earthquakes(event_time_utc);
CREATE INDEX IF NOT EXISTS idx_eq_magnitude ON earthquakes(magnitude);
CREATE INDEX IF NOT EXISTS idx_eq_location_id ON earthquakes(location_id);
CREATE INDEX IF NOT EXISTS idx_weather_eq_id ON weather_observations(earthquake_id);
CREATE INDEX IF NOT EXISTS idx_weather_time ON weather_observations(observation_time_utc);
