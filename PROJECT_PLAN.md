# Project Development Plan: Real-Time Air Quality Monitoring & MLOps Platform
**Master Intelligence Artificielle Embarquée (MIAE) — Module: DataOps & MLOps**  
**Supervision:** Prof. Yasmine LAMARI  

---

## 1. Executive Summary & Context

This project designs and implements an end-to-end industrial DataOps & MLOps platform for real-time air quality monitoring and anomaly detection. 

### Key Innovations in this Plan:
1. **Historical Data Foundation:** Ingest historical ground-truth data from the OpenAQ monitoring station ([Location 3847229](https://explore.openaq.org/locations/3847229) / OpenAQ API).
2. **Multi-Sandbox ML Testing Framework:** Create isolated experimentation sandboxes to benchmark competing ML algorithms across three core problem spaces (Anomaly Detection, H+1 Pollution Forecasting, Sensor Clustering).
3. **Automated Model Selection & Champion Promotion:** Use MLflow Tracking & Registry to evaluate performance (accuracy, latency, memory footprint) and promote the winning models to `Production`.
4. **Real-Time Production Scoring:** Deploy the Champion model into the streaming pipeline via a low-latency FastAPI inference service and Spark/Python stream consumer.
5. **Continuous DataOps/MLOps Lifecycle:** Automate retraining, data validation, pipeline alerting, and backfilling via Apache Airflow, paired with a metadata catalog and live dashboards.

![DataOps & MLOps Architecture](docs/architecture_diagram.jpg)

```
                      +-------------------------------------------------------------+
                      |                   DATA INGESTION LAYER                     |
                      |  OpenAQ Historical Data (API/CSV)  +  IoT Realtime Producer |
                      +-----------------------------+-------------------------------+
                                                    |
                                                    v
                      +-------------------------------------------------------------+
                      |                  STREAMING / BUFFER LAYER                   |
                      |            Apache Kafka (KRaft Mode: 3 Topics)              |
                      |       [raw_data] -> [processed_data] -> [anomalies]         |
                      +-----------------------------+-------------------------------+
                                                    |
                                                    v
                      +-------------------------------------------------------------+
                      |               PROCESSING & STORAGE LAYER                    |
                      |   Spark Structured Streaming / Python Consumer              |
                      |   PostgreSQL (Raw, Cleaned, Aggregated, Predictions)        |
                      +--------------+-------------------------------+--------------+
                                     |                               |
       +-----------------------------v-------------------+           v
       |           OFFLINE SANDBOX EXPERIMENTATION       |  +-----------------------+
       | - Sandbox A: Anomaly Detection Mechanisms       |  |   APACHE AIRFLOW      |
       | - Sandbox B: Forecasting (H+1) Mechanisms       |  | - Daily Pipeline DAG  |
       | - Sandbox C: Clustering Mechanisms              |  | - Backfill DAG        |
       | - Automated Benchmarking & Selection            |  | - Sensor Waits        |
       +-----------------------------+-------------------+  | - Alerting (Slack)    |
                                     |                      +-----------+-----------+
                                     v                                  |
                      +----------------------------------+              |
                      |        MLFLOW REGISTRY           |<-------------+
                      | (Candidate Evaluation -> Prod)   |
                      +--------------+-------------------+
                                     |
                                     v
                      +-------------------------------------------------------------+
                      |               REAL-TIME PRODUCTION SERVING                  |
                      |   FastAPI Microservice (Live Kafka/REST inference)          |
                      +-----------------------------+-------------------------------+
                                                    |
                                                    v
                      +-------------------------------------------------------------+
                      |           GOVERNANCE & VISUALIZATION LAYER                  |
                      |   Data Catalog (Data Lineage, Metadata, Quality Rules)      |
                      |   Metabase / Superset Dashboard (Live AQ, Drift, DataOps)   |
                      +-------------------------------------------------------------+
```

---

## 2. Data Strategy: OpenAQ Ingestion & Streaming Simulation

### 2.1 Historical Data Acquisition (OpenAQ Station #3847229)
* **Target Location:** OpenAQ Station 3847229 (Paris / European monitoring coordinates).
* **Target Pollutants & Measurements:**
  * Fine Particulate Matter: $\text{PM}_{2.5}$ and $\text{PM}_{10}$ ($\mu\text{g/m}^3$)
  * Gaseous Pollutants: $\text{NO}_2$ and $\text{O}_3$ ($\mu\text{g/m}^3$ / ppm)
  * Meteorological Features: Temperature ($^\circ\text{C}$), Relative Humidity ($\%$)
* **Acquisition Script:** `src/data/download_openaq.py`
  * Pulls full hourly historical time-series via OpenAQ v3 REST API.
  * Exports partitioned Parquet / CSV files into `data/historical/`.
  * Creates clean training, validation, and testing splits (time-based split: e.g., 70% train, 15% validation, 15% out-of-time test).

### 2.2 Streaming Producer & IoT Simulator
* **Real-Time Mode:** `src/streaming/producer.py` streams messages into Kafka topic `raw_data`.
* **Modes Supported:**
  * **Replay Mode:** Streams historical OpenAQ measurements chronologically with configurable acceleration factors (e.g., 1x, 10x, 60x).
  * **Synthetic IoT Simulator:** Injects realistic sensor variations, missing readings, drift, and deliberate anomaly spikes (e.g., industrial discharge, sensor sensor freezing).

**Standardized JSON Schema:**
```json
{
  "sensor_id": "CAP_PARIS_001",
  "timestamp": "2024-01-15T14:30:00Z",
  "location": {
    "lat": 48.8566,
    "lon": 2.3522
  },
  "measurements": {
    "pm2_5": 12.5,
    "pm10": 25.3,
    "no2": 40.2,
    "o3": 80.1,
    "temperature": 22.5,
    "humidity": 65.0
  },
  "status": "active"
}
```

---

## 3. The Multi-Sandbox Machine Learning Architecture (Docker-Isolated)

To guarantee robustness, complete isolation, and reproducible benchmarking, the project implements a **Multi-Sandbox Docker Architecture**. 

### 3.1 Strict Isolation & One-Algorithm-Per-Sandbox Principles
1. **Strict 1-to-1 Sandbox Isolation:** Each sandbox runs inside its own isolated Docker container dedicated to **exactly one anomaly detection algorithm**, with its own `Dockerfile`, independent Python `requirements.txt` (e.g., Scikit-learn vs. XGBoost vs. PyTorch), and constrained CPU/RAM quotas.
2. **Single Shared Read-Only Historical Dataset:** All 3 sandboxes mount the exact same historical dataset (`data/historical/openaq_history.csv`) as **Read-Only (`:ro`)** at `/data`, guaranteeing a fair, apples-to-apples comparison on identical data.
3. **In-Memory Task Preparation (`data_loader.py`):** Each sandbox derives the standardized anomaly labels and chronological 80/20 split in memory upon loading `/data/openaq_history.csv`.
4. **Unified Tracking & Champion Election:** Each teammate's sandbox saves metrics to its own `reports/` folder (and logs to **MLflow Tracking** when online) and its trained artifact to its own `models/` folder; `src/ml/evaluate_champion.py` scans all sandboxes to promote the winning Anomaly Detection Champion to **Production**.

```
                           Raw Historical OpenAQ Dataset
                          (data/historical/openaq_history.csv)
                                         |
                     [Mounted Read-Only (:ro) at /data in Each Container]
                                         |
     +-----------------------------------+-----------------------------------+
     |                                   |                                   |
     v                                   v                                   v
+-----------------------------+ +-----------------------------+ +-----------------------------+
| SANDBOX 1: ISOLATION FOREST | | SANDBOX 2: XGBOOST          | | SANDBOX 3: AUTOENCODER      |
| Container:                  | | Container:                  | | Container:                  |
|  sandbox_isolation_forest   | |  sandbox_xgboost            | |  sandbox_autoencoder        |
| Algorithm:                  | | Algorithm:                  | | Algorithm:                  |
|  Unsupervised Outlier Tree  | |  Supervised XGBClassifier   | |  PyTorch Deep Autoencoder   |
+--------------+--------------+ +--------------+--------------+ +--------------+--------------+
               |                               |                               |
               \-------------------------------+-------------------------------/
                                               | (Logs metrics & artifacts)
                                               v
                              +---------------------------------+
                              | MLFLOW TRACKING & BENCHMARKS    |
                              |  - 3-Algorithm Leaderboard      |
                              |  - Champion Election (Max F1)   |
                              +----------------+----------------+
                                               |
                                               v
                              +---------------------------------+
                              | MLFLOW MODEL REGISTRY (PROD)    |
                              |  (1 Winning Anomaly Detector)   |
                              +---------------------------------+
```

### 3.2 Sandbox 1: Isolation Forest (Unsupervised Anomaly Detection)
* **Docker Service:** `sandbox_isolation_forest` (`src/sandboxes/sandbox_isolation_forest/Dockerfile`)
* **Data Source:** Shared read-only `data/historical/openaq_history.csv` via `data_loader.py`.
* **Mechanism:** Unsupervised `IsolationForest` isolating outliers based on random decision tree path lengths without relying on anomaly labels during training.
* **Key Evaluation Metrics:** Precision, Recall, $F_1\text{-score}$, ROC-AUC, inference latency per sample ($< 10\text{ ms}$).

### 3.3 Sandbox 2: XGBoost Classifier (Supervised Anomaly Detection)
* **Docker Service:** `sandbox_xgboost` (`src/sandboxes/sandbox_xgboost/Dockerfile`)
* **Data Source:** Shared read-only `data/historical/openaq_history.csv` via `data_loader.py`.
* **Mechanism:** Supervised gradient-boosted trees (`XGBClassifier`) with class-imbalance weighting (`scale_pos_weight`) trained on WHO threshold exceedances and injected sensor spikes.
* **Key Evaluation Metrics:** Precision, Recall, $F_1\text{-score}$, ROC-AUC, inference latency per sample ($< 10\text{ ms}$).

### 3.4 Sandbox 3: Deep Reconstruction Autoencoder (Deep Learning Anomaly Detection)
* **Docker Service:** `sandbox_autoencoder` (`src/sandboxes/sandbox_autoencoder/Dockerfile`)
* **Data Source:** Shared read-only `data/historical/openaq_history.csv` via `data_loader.py`.
* **Mechanism:** PyTorch `AutoencoderNet` trained exclusively on normal observations (`y_train == 0`); reconstruction error exceeding the training 95th-percentile threshold $\tau$ flags anomalies.
* **Key Evaluation Metrics:** Precision, Recall, $F_1\text{-score}$, ROC-AUC, inference latency per sample ($< 10\text{ ms}$).

### 3.5 Manual Champion Review & Promotion Protocol (Human-in-the-Loop)
1. Each teammate works independently inside their assigned sandbox folder and runs it on its own:
   ```bash
   # Member 1 — Isolation Forest
   cd src/sandboxes/sandbox_isolation_forest && docker compose up --build

   # Member 2 — XGBoost Classifier
   cd src/sandboxes/sandbox_xgboost && docker compose up --build

   # Member 3 — Deep Autoencoder
   cd src/sandboxes/sandbox_autoencoder && docker compose up --build
   ```
2. Each run logs metrics into its own `<sandbox>/reports/` folder (plus **MLflow Tracking** when online) and saves its model into `<sandbox>/models/`.
3. **Manual Review & Promotion:** `src/ml/evaluate_champion.py` prints the comparison leaderboard (Accuracy, $F_1$, Precision, Recall, ROC-AUC, Latency) **without** automatically overwriting Production. After reviewing the metrics, the team explicitly promotes the chosen model:
   ```bash
   # Interactive review & choice
   python3 src/ml/evaluate_champion.py

   # Compare-only (read-only leaderboard)
   python3 src/ml/evaluate_champion.py --compare-only

   # Explicit manual promotion to Production
   python3 src/ml/evaluate_champion.py --promote sandbox_xgboost
   ```

---

## 4. Production Real-Time Inference Architecture

Once the champion models are elected, they are deployed directly into the live production stream.

```
       [Kafka: raw_data]
              |
              v
     [Spark / Python Consumer]
              |
              |---> [Data Cleaning & Schema Validation]
              |
              |---> [HTTP / gRPC / Embedded Call] ---> [FastAPI Model Server]
              |                                        - Loads Champion from MLflow
              |                                        - In-memory fast scoring
              |                                        - Returns: is_anomaly, h1_pred
              |
              +---> If Anomaly: Publish to [Kafka: anomalies]
              |
              +---> Publish Enriched Event to [Kafka: processed_data]
              |
              +---> Persist Batch into [PostgreSQL: air_quality_measurements]
```

### 4.1 Production Components
1. **Model Serving Service (FastAPI):**
   * Exposes `/predict/anomaly` and `/predict/forecast`.
   * On startup, pulls the current `Production` model artifact from the MLflow artifact repository or local mounted volume.
   * Provides health endpoints (`/health`, `/metadata`) including active model version.
2. **Real-Time Consumer Enrichment (Spark Structured Streaming / Python):**
   * Consumes `raw_data`.
   * Cleans missing values, scales features consistent with training preprocessing pipelines.
   * Invokes prediction logic.
   * Routes events:
     * Standard readings $\rightarrow$ Kafka topic `processed_data`.
     * Confirmed anomalies $\rightarrow$ Kafka topic `anomalies` + notification trigger.
     * All records $\rightarrow$ PostgreSQL table `air_quality_measurements`.

---

## 5. Apache Airflow Orchestration & DataOps Automation

Airflow guarantees reliability, automated continuous training, backfilling, and pipeline health.

```
+-----------------------------------------------------------------------------------+
|                            AIRFLOW DAILY PIPELINE DAG                             |
|                                                                                   |
|  [Wait Sensor Data] -> [Validate Data Quality] -> [Extract Training Batch]        |
|                                                          |                        |
|                                                          v                        |
|  [Deploy If Better] <-- [Model Improvement?] <-- [Evaluate Model] <-- [Train Model|
|         |                     |                                                   |
|         v                     v                                                   |
|  (Update MLflow Prod)    (Keep Current)                                           |
+-----------------------------------------------------------------------------------+
```

### 5.1 DAG 1: Daily Retraining & Quality Validation (`daily_mlops_pipeline.py`)
1. **Sensor Task (`Airflow Sensor`):** Checks that streaming ingestion has processed at least $N$ records in the last 24 hours.
2. **Data Quality Validation (`Great Expectations` / SQL validation):**
   * No missing timestamps; measurements within physical limits ($\text{PM}_{2.5} \in [0, 1000]$).
3. **Model Retraining (`MLflowOperator` / DockerOperator):**
   * Runs retraining with the latest 30-day sliding window.
4. **Model Evaluation & Challenger Comparison:**
   * Tests candidate model against the current Production champion on the latest holdout set.
5. **Conditional Branching (`BranchPythonOperator`):**
   * If $\text{Metric}_{\text{challenger}} > \text{Metric}_{\text{production}} + \epsilon$:
     * Tag as `Production` in MLflow Registry.
     * Trigger FastAPI hot-reload notification webhook.
   * Else: Log rejection and finish.
6. **Failure Alerts:** Real-time Slack/Email alerts triggered via `on_failure_callback`.

### 5.2 DAG 2: Historical Backfill & Replay (`historical_backfill_pipeline.py`)
* Allows parametric re-execution over past dates from OpenAQ historical archives to populate PostgreSQL without disrupting live streaming.

---

## 6. Data Catalog & Observability

### 6.1 Data Catalog (Lightweight / PostgreSQL + Amundsen alternative)
* **Metadata Store:** Stores catalog tables describing:
  * Ingestion sources (OpenAQ API, IoT simulator).
  * Data Lineage: `Kafka raw_data` $\rightarrow$ `Spark ETL` $\rightarrow$ `processed_data` $\rightarrow$ `Postgres tables` $\rightarrow$ `ML Features`.
  * Data Dictionary: Descriptions, units ($\mu\text{g/m}^3$), data types, physical constraints.
  * Quality Metrics: Completeness percentage, duplicate count, update freshness latency.

### 6.2 Monitoring & Visual Dashboards (Metabase / Superset)
* **Dashboard 1: Real-Time Air Quality Operations:**
  * Live sensor map with gauge widgets for $\text{PM}_{2.5}, \text{PM}_{10}, \text{NO}_2, \text{O}_3$.
  * Real-time anomaly feed displaying alerts triggered in the last 60 minutes.
* **Dashboard 2: MLOps Model Performance & Drift:**
  * Tracking predictions vs actual ground truth over time.
  * Concept & data drift tracking (Kolmogorov-Smirnov test on streaming feature distributions).
* **Dashboard 3: DataOps Pipeline Health:**
  * Kafka consumer lag metrics, Airflow task duration, pipeline SLA adherence.

---

## 7. Project Phased Roadmap & Milestones

| Phase | Duration | Core Deliverables | Tools & Stack |
| :--- | :--- | :--- | :--- |
| **Phase 1: Foundation & Streaming Ingestion** | Weeks 1–2 | • OpenAQ downloader script<br>• Kafka 3-topic cluster configuration<br>• IoT generator & real-time streaming producer<br>• Spark/Python consumer writing to PostgreSQL | Docker, Kafka, Python, Spark, PostgreSQL |
| **Phase 2: Multi-Sandbox ML Experimentation** | Weeks 3–4 | • Multi-sandbox setup (A: Anomaly, B: Forecast, C: Clustering)<br>• OpenAQ historical baseline training<br>• MLflow Tracking experiment logging<br>• Benchmark matrix & Champion selection logic | MLflow, Scikit-Learn, XGBoost, PyTorch/Keras |
| **Phase 3: Production Serving & Real-Time Scoring** | Week 5 | • FastAPI microservice reading MLflow Production model<br>• Streaming consumer scoring integration<br>• Real-time anomaly routing into `anomalies` topic | FastAPI, MLflow Client, Kafka, Docker |
| **Phase 4: Airflow Orchestration & DataOps** | Weeks 6–7 | • Daily pipeline DAG with sensors<br>• Champion vs Challenger automated promotion DAG<br>• Historical backfill DAG<br>• Slack/Email error alerting | Apache Airflow, DockerOperator, PostgreSQL |
| **Phase 5: Catalog, Dashboards & Drift Monitoring** | Week 8 | • Metadata catalog & data lineage tables<br>• Metabase / Superset dashboards (Air Quality, MLOps, DataOps)<br>• Quality & drift detection checks | Metabase / Superset, PostgreSQL, Python |
| **Phase 6: Final Integration, LaTeX Report & Defense** | Week 9 | • Full end-to-end integration testing<br>• Academic LaTeX technical report (Overleaf)<br>• 20-min presentation deck & video demo | LaTeX, Git, Docker-compose |

---

## 8. Concrete Repository Directory Structure

```
airquality-datamlops-platform/
├── .env.example
├── README.md
├── PROJECT_PLAN.md
├── docker/
│   ├── docker-compose.yml             # Main production stack (Kafka, Postgres, Airflow, MLflow, FastAPI)
│   └── init-db/
│       ├── 01_create_schema.sql       # PostgreSQL measurements & anomaly tables
│       └── 02_create_catalog.sql      # Data catalog & metadata schema
├── config/
│   ├── kafka_config.yaml
│   └── airflow_config.env
├── data/
│   └── historical/                    # Shared OpenAQ historical dataset (mounted :ro across sandboxes)
├── src/
│   ├── streaming/
│   │   ├── producer.py                # Replay OpenAQ or synthetic IoT generator
│   │   ├── spark_consumer.py          # Structured streaming consumer + clean + store
│   │   ├── Dockerfile
│   │   └── Dockerfile.spark
│   ├── sandboxes/                     # Autonomous Teammate-Owned Sandbox Folders
│   │   ├── common/
│   │   │   ├── data_loader.py         # Standardized anomaly dataset loader
│   │   │   └── mlflow_utils.py        # Logging helpers
│   │   ├── sandbox_isolation_forest/  # Member 1: Unsupervised Isolation Forest
│   │   │   ├── docker-compose.yml
│   │   │   ├── Dockerfile
│   │   │   ├── requirements.txt
│   │   │   ├── run.py
│   │   │   ├── models/
│   │   │   └── reports/
│   │   ├── sandbox_xgboost/           # Member 2: Supervised XGBoost Classifier
│   │       ├── docker-compose.yml
│   │       ├── Dockerfile
│   │       ├── requirements.txt
│   │       ├── run.py
│   │       ├── models/
│   │       └── reports/
│   │   └── sandbox_autoencoder/       # Member 3: PyTorch Deep Autoencoder
│   │       ├── docker-compose.yml
│   │       ├── Dockerfile
│   │       ├── requirements.txt
│   │       ├── run.py
│   │       ├── models/
│   │       └── reports/
│   ├── ml/
│   │   ├── evaluate_champion.py       # Manual sandbox comparator & Production promoter
│   │   └── api/
│   │       ├── main.py                # FastAPI prediction server
│   │       └── Dockerfile
│   ├── airflow/
│   │   ├── dags/
│   │   │   ├── daily_mlops_pipeline.py
│   │   │   └── historical_backfill.py
│   │   └── plugins/
│   │       └── mlflow_custom_operator.py
│   └── catalog/
│       ├── catalog_service.py         # Lineage & metadata ingestion
│       └── schemas.py
└── reports/
    ├── latex/                         # Overleaf LaTeX technical report
    └── presentation/                  # Slide deck & demo outline
```

---

## 9. Final Deliverables Mapping (Academic Requirements)

1. **Livrable 1 — Code & Infrastructure:**
   * Clean GitHub repository with complete Docker Compose stack.
   * Functional Airflow DAGs, Spark/Python streaming jobs, MLflow tracking.
   * Comprehensive `README.md` and installation guide.
   * Project management tracking (GitHub Projects / Jira board).

2. **Livrable 2 — Technical Report (LaTeX / Overleaf):**
   * Detailed architecture diagrams with end-to-end dataflow.
   * Theoretical justification of chosen ML mechanisms & trade-off analysis.
   * Experimental results table comparing Sandbox mechanisms (Latency, $F_1$, RMSE).
   * DataOps/MLOps best practices (lineage, data quality, CI/CD).

3. **Livrable 3 — Presentation & Demonstration:**
   * 20-minute defense presentation deck.
   * Live demonstration showing:
     1. Live streaming producer injecting data into Kafka.
     2. Spark streaming processing and writing to PostgreSQL.
     3. FastAPI predicting anomalies in real-time.
     4. MLflow UI showing experiments and model registry.
     5. Airflow DAG execution and Slack alert on failure.
     6. Visual dashboard displaying live metrics and anomalies.

