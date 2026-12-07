-- Donnees propres (normales + anomalies) produites par l'ETL Spark.
-- is_anomaly est calcule par les regles OMS (pas par un modele ML) :
-- c'est l'etiquette utilisee par le DAG d'entrainement quotidien.
CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id SERIAL PRIMARY KEY,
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

-- Statistiques par capteur et par lot ETL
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

-- Qualite des donnees par capteur et par lot ETL (lue par Grafana)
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
