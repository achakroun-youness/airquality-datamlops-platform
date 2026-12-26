-- =============================================================================
-- Architecture Medallion (Bronze -> Silver -> Gold) + Monitoring / Alertes
-- Les tables physiques restent dans `public` (compatibilite Grafana / ML / Catalog)
-- et sont exposees dans les schemas `bronze`, `silver`, `gold` pour Adminer.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- BRONZE : donnees brutes telles que recues de Kafka `raw_data` (sans nettoyage)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze_air_quality_raw (
    id SERIAL PRIMARY KEY,
    batch_id VARCHAR(40) NOT NULL,
    kafka_partition INT,
    kafka_offset BIGINT,
    raw_payload TEXT NOT NULL,
    sensor_id VARCHAR(50),
    raw_timestamp VARCHAR(64),
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    o3 DOUBLE PRECISION,
    temperature DOUBLE PRECISION,
    humidity DOUBLE PRECISION,
    status VARCHAR(30),
    ingested_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC')
);

CREATE INDEX IF NOT EXISTS idx_bronze_batch ON bronze_air_quality_raw (batch_id);
CREATE INDEX IF NOT EXISTS idx_bronze_ingested ON bronze_air_quality_raw (ingested_at DESC);

-- -----------------------------------------------------------------------------
-- SILVER : donnees nettoyees, validees, dedoublonnees + regles OMS (is_anomaly)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id SERIAL PRIMARY KEY,
    batch_id VARCHAR(40),
    sensor_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    o3 DOUBLE PRECISION,
    temperature DOUBLE PRECISION,
    humidity DOUBLE PRECISION,
    status VARCHAR(20),
    is_anomaly BOOLEAN DEFAULT FALSE,
    anomaly_rules VARCHAR(100),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_sensor_timestamp ON air_quality_measurements (sensor_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_is_anomaly ON air_quality_measurements (is_anomaly);
CREATE INDEX IF NOT EXISTS idx_measurements_batch ON air_quality_measurements (batch_id);

-- -----------------------------------------------------------------------------
-- GOLD : indicateurs agreges (par lot, par jour) + qualite + surveillance APIs
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS air_quality_batch_metrics (
    id SERIAL PRIMARY KEY,
    batch_id VARCHAR(40),
    sensor_id VARCHAR(50) NOT NULL,
    batch_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    record_count INT NOT NULL,
    anomaly_count INT DEFAULT 0,
    avg_pm2_5 DOUBLE PRECISION, median_pm2_5 DOUBLE PRECISION, min_pm2_5 DOUBLE PRECISION,
    peak_pm2_5 DOUBLE PRECISION, std_pm2_5 DOUBLE PRECISION,
    avg_pm10 DOUBLE PRECISION, median_pm10 DOUBLE PRECISION, min_pm10 DOUBLE PRECISION,
    peak_pm10 DOUBLE PRECISION, std_pm10 DOUBLE PRECISION,
    avg_no2 DOUBLE PRECISION, median_no2 DOUBLE PRECISION, min_no2 DOUBLE PRECISION,
    peak_no2 DOUBLE PRECISION, std_no2 DOUBLE PRECISION,
    avg_o3 DOUBLE PRECISION, median_o3 DOUBLE PRECISION, min_o3 DOUBLE PRECISION,
    peak_o3 DOUBLE PRECISION, std_o3 DOUBLE PRECISION,
    avg_temperature DOUBLE PRECISION,
    avg_humidity DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS gold_air_quality_daily (
    day DATE NOT NULL,
    sensor_id VARCHAR(50) NOT NULL,
    total_readings INT NOT NULL,
    anomaly_count INT NOT NULL DEFAULT 0,
    anomaly_rate DOUBLE PRECISION,
    avg_pm2_5 DOUBLE PRECISION,
    median_pm2_5 DOUBLE PRECISION,
    max_pm2_5 DOUBLE PRECISION,
    avg_pm10 DOUBLE PRECISION,
    max_pm10 DOUBLE PRECISION,
    avg_no2 DOUBLE PRECISION,
    avg_o3 DOUBLE PRECISION,
    avg_temperature DOUBLE PRECISION,
    avg_humidity DOUBLE PRECISION,
    air_quality_grade VARCHAR(16) NOT NULL,
    updated_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
    PRIMARY KEY (day, sensor_id)
);

CREATE TABLE IF NOT EXISTS data_quality_metrics (
    id SERIAL PRIMARY KEY,
    batch_id VARCHAR(40) NOT NULL,
    batch_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    sensor_id VARCHAR(50) NOT NULL,
    raw_count INT NOT NULL,
    null_count INT NOT NULL,
    meteo_null_count INT NOT NULL,
    invalid_count INT NOT NULL,
    duplicate_count INT NOT NULL,
    clean_count INT NOT NULL,
    anomaly_count INT NOT NULL,
    completeness_rate DOUBLE PRECISION,
    validity_rate DOUBLE PRECISION,
    anomaly_rate DOUBLE PRECISION,
    status VARCHAR(10) NOT NULL,
    issues TEXT
);

CREATE INDEX IF NOT EXISTS idx_quality_batch ON data_quality_metrics (batch_time DESC);

CREATE TABLE IF NOT EXISTS platform_alerts (
    id SERIAL PRIMARY KEY,
    alert_time TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
    source VARCHAR(100) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    title VARCHAR(200) NOT NULL,
    message TEXT NOT NULL,
    details TEXT
);

CREATE INDEX IF NOT EXISTS idx_platform_alerts_time ON platform_alerts (alert_time DESC);

-- -----------------------------------------------------------------------------
-- Schemas Medallion (vues dediees pour naviguer par couche dans Adminer)
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE OR REPLACE VIEW bronze.raw_measurements AS
    SELECT * FROM public.bronze_air_quality_raw;

CREATE OR REPLACE VIEW silver.clean_measurements AS
    SELECT * FROM public.air_quality_measurements;

CREATE OR REPLACE VIEW silver.anomalies AS
    SELECT * FROM public.air_quality_measurements WHERE is_anomaly = TRUE;

CREATE OR REPLACE VIEW gold.batch_metrics AS
    SELECT * FROM public.air_quality_batch_metrics;

CREATE OR REPLACE VIEW gold.daily_summary AS
    SELECT * FROM public.gold_air_quality_daily;

CREATE OR REPLACE VIEW gold.data_quality AS
    SELECT * FROM public.data_quality_metrics;

CREATE OR REPLACE VIEW gold.platform_alerts AS
    SELECT * FROM public.platform_alerts;
