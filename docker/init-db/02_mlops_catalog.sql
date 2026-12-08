-- Tables MLOps et Data Catalog (créées aussi à l'exécution si la base existe déjà).
-- model_training_runs : historique des entraînements (DAG daily_air_quality_pipeline).
-- catalog_* : Data Catalog (DAG catalog_metadata_ingestion, interface web data_catalog).

CREATE TABLE IF NOT EXISTS model_training_runs (
    id SERIAL PRIMARY KEY,
    trained_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
    dag_run_id VARCHAR(250),
    mlflow_run_id VARCHAR(64),
    model_name VARCHAR(100),
    algorithm VARCHAR(100),
    n_rows INT,
    accuracy DOUBLE PRECISION,
    f1 DOUBLE PRECISION,
    precision_score DOUBLE PRECISION,
    recall DOUBLE PRECISION,
    roc_auc DOUBLE PRECISION,
    champion_version VARCHAR(20),
    champion_f1 DOUBLE PRECISION,
    promoted BOOLEAN NOT NULL DEFAULT FALSE,
    deployed_version VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS catalog_datasets (
    name VARCHAR(150) PRIMARY KEY,
    kind VARCHAR(30) NOT NULL,
    system VARCHAR(50),
    description TEXT,
    owner VARCHAR(100),
    location TEXT,
    row_count BIGINT,
    last_data_at TIMESTAMP,
    freshness_minutes DOUBLE PRECISION,
    freshness_threshold_minutes INT,
    completeness DOUBLE PRECISION,
    quality_status VARCHAR(12),
    details TEXT,
    discovered BOOLEAN DEFAULT FALSE,
    ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS catalog_columns (
    dataset_name VARCHAR(150) NOT NULL,
    column_name VARCHAR(150) NOT NULL,
    ordinal INT,
    data_type VARCHAR(80),
    is_nullable BOOLEAN,
    is_critical BOOLEAN DEFAULT FALSE,
    completeness DOUBLE PRECISION,
    PRIMARY KEY (dataset_name, column_name)
);

CREATE TABLE IF NOT EXISTS catalog_lineage (
    source VARCHAR(150) NOT NULL,
    target VARCHAR(150) NOT NULL,
    transformation TEXT,
    job VARCHAR(100),
    job_last_state VARCHAR(20),
    job_last_run_at TIMESTAMP,
    valid BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (source, target)
);

CREATE TABLE IF NOT EXISTS catalog_sensors (
    sensor_id VARCHAR(50) PRIMARY KEY,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    declared BOOLEAN DEFAULT FALSE,
    first_seen TIMESTAMP,
    last_seen TIMESTAMP,
    row_count BIGINT DEFAULT 0,
    anomaly_rate DOUBLE PRECISION,
    status VARCHAR(12),
    ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS catalog_quality_history (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(150) NOT NULL,
    measured_at TIMESTAMP NOT NULL,
    row_count BIGINT,
    completeness DOUBLE PRECISION,
    freshness_minutes DOUBLE PRECISION,
    quality_status VARCHAR(12)
);

CREATE INDEX IF NOT EXISTS idx_catalog_quality_hist ON catalog_quality_history (dataset_name, measured_at DESC);
