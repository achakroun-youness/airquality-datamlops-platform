# Air Quality Monitoring & MLOps Platform

End-to-end DataOps and MLOps platform for real-time air quality monitoring and anomaly detection on IoT sensor streams.
Master in Embedded AI (MIAE), DataOps & MLOps module, supervised by Prof. Yasmine Lamari.

Air quality measurements from 10 sites in Morocco are collected every 10 minutes, streamed through Kafka, cleaned and
validated with Spark, stored in PostgreSQL, scored by a champion model served over a REST API, and monitored in Grafana.
Airflow orchestrates the whole chain, MLflow tracks and versions the models, and a small data catalog documents every
dataset, its lineage and its quality.

## Architecture

```
 Open-Meteo API ──► Collector (Airflow, every 10 min) ──► Kafka ──► Spark ETL (Airflow, every 10 min) ──► PostgreSQL
 (10 sites)                                              raw_data     validation, cleaning, WHO rules      │
                                                         processed_data                                    │
                                                         anomalies                                         │
                                                                                                           ▼
        ┌───────────────────────────────────────────────────────────────────────────────────────────────────────┐
        │  Daily pipeline (Airflow): sensors ─► train (MLflow) ─► champion/challenger ─► promote ─► reload API   │
        └───────────────────────────────────────────────────────────────────────────────────────────────────────┘
                 │                                      │                                   │
                 ▼                                      ▼                                   ▼
          MLflow Registry                       FastAPI /predict/anomaly           Grafana + Data Catalog
          alias "production"                    (MLflow → local file → WHO rules)   (read PostgreSQL)
```

| Phase | What it covers | Where |
|---|---|---|
| 1. Ingestion and streaming | Collection from Open-Meteo, Kafka topics, Spark ETL, PostgreSQL schema | `src/etl/`, `dags/eayy_*.py`, `docker/init-db/` |
| 2. Orchestration | Airflow DAGs, sensors, alerts on failure, retraining | `dags/` |
| 3. ML lifecycle | Three sandboxes, manual comparator, MLflow tracking and Registry, FastAPI serving | `src/sandboxes/`, `src/ml/`, `src/mlops/` |
| 4. Catalog and dashboards | Metadata catalog with lineage, four Grafana dashboards | `src/catalog/`, `docker/grafana/` |

## Services and ports

| Service | URL | Purpose |
|---|---|---|
| Airflow | http://localhost:8080 | DAGs (login `admin` / `admin`) |
| MLflow | http://localhost:5000 | Experiments and model registry |
| Grafana | http://localhost:3000 | DataOps & quality dashboards and alerts (login `admin` / `admin`) |
| Client Portal (Node-RED) | http://localhost:1880/dashboard | Modern client UI: city air quality, live XGBoost prediction form, ML accuracy, per-container Docker CPU/RAM |
| Data Catalog | http://localhost:8090 | Datasets, lineage, sensors (JSON API at `/docs`) |
| Adminer | http://localhost:8082 | PostgreSQL explorer (`bronze`, `silver`, `gold`, `public` schemas) |
| Prediction API | http://localhost:8001 | `/health`, `/predict/anomaly`, `/models/reload` |
| PostgreSQL | localhost:5432 | Database `airquality_db` |
| Kafka | localhost:9092 | Topics `raw_data`, `processed_data`, `anomalies` |

## Quick start

Requirements: Docker Desktop with Compose v2, about 8 GB of free memory, and Python 3.10+ if you want the demo data script.

```bash
git clone https://github.com/achakroun-youness/airquality-datamlops-platform.git
cd airquality-datamlops-platform
cp .env.example .env          # Windows CMD: copy .env.example .env

# Review .env first. Clear ALERT_WEBHOOK_URL and ALERT_EMAIL_TO for a local test.
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.airflow.yml config -q
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.airflow.yml up -d --build
```

The first build takes several minutes. Check that the containers are up with
`docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.airflow.yml ps`.

Then, in Airflow (http://localhost:8080), switch on and trigger the DAGs below.

### Demo data

A fresh database has no history, so the training DAG stops with "not enough data". To fill the database with five days of
demo measurements for the 10 sites (tagged `status='demo'`):

```bash
pip install psycopg2-binary sqlalchemy
python scripts/seed_demo_data.py --days 5       # remove it later with: --purge
```

## Airflow DAGs

| DAG | Schedule | Role |
|---|---|---|
| `eayy_etl_spark_pg` | every 10 min | Unified parallel Medallion ETL: parallel North/South Open-Meteo collection → Kafka `raw_data` → Bronze → Silver (WHO rules) → Quality Gate → parallel Gold (batch + daily) |
| `eayy_backfill_historique` | daily (`days` param) | Checks daily for missing hourly history across the 10 sites; if gaps exist, sends a notification and auto-backfills Bronze → Silver → Gold with zero hourly duplicates |
| `daily_air_quality_pipeline` | daily | Waits for fresh data and the end of the ETL, trains XGBoost in MLflow, compares it with the champion, promotes it if it is better, reloads the API |
| `catalog_metadata_ingestion` | hourly | Updates the Data Catalog (tables, topics, models, sensors, quality) |

The daily pipeline uses three custom operators in `src/mlops/mlflow_operators.py`: `MLflowTrainOperator`,
`MLflowChampionChallengerOperator` (a branch operator) and `MLflowPromoteModelOperator`. The champion is the model behind
the MLflow alias `production`.

## Machine learning

Three isolated sandboxes benchmark anomaly detectors on the same historical dataset (`data/historical/openaq_history.csv`,
2 880 hourly rows, chronological 80/20 split, 576 test rows):

| Sandbox | F1 | ROC-AUC |
|---|---|---|
| XGBoost | 0.986 | 1.000 |
| Autoencoder (PyTorch) | 0.558 | 0.857 |
| Isolation Forest | 0.506 | 0.916 |

The XGBoost score is close to perfect because the label `is_anomaly` is derived from the WHO thresholds on `pm2_5`,
`pm10` and `no2`, which are also model inputs. Without these three columns the F1 drops to 0.153, and the threshold rule
alone reaches 0.892. See `src/sandboxes/sandbox_xgboost/README.md` for the full analysis.

Run a sandbox on its own:

```bash
cd src/sandboxes/sandbox_xgboost
docker compose up --build
```

`python src/ml/evaluate_champion.py` compares the sandbox reports and prints a ranking. It never promotes a model on its
own.

## Prediction API

```bash
curl http://localhost:8001/health

curl -X POST http://localhost:8001/predict/anomaly -H "Content-Type: application/json" -d '{
  "sensor_id": "AGADIR_CENTRE", "timestamp": "2026-12-08T10:00:00Z",
  "pm2_5": 19.7, "pm10": 44.9, "no2": 5.7, "o3": 48.0, "temperature": 14.1, "humidity": 95.0
}'
```

The API loads `models:/air_quality_anomaly_model@production` from MLflow. If MLflow is unreachable it falls back to the
promoted file in `models/production/`, and then to the WHO rules, so it always answers. `POST /models/reload` reloads the
model without restarting the container. The median latency is about 2 ms.

## Dashboards and catalog

Grafana provisions its data sources and dashboards from `docker/grafana/`:

- **Air quality in real time**: pollutants by site with WHO thresholds, map, latest reading, anomaly rate.
- **Data quality**: freshness, validity and completeness per batch, status per site, six alert rules (including API downtime and critical workflow alerts).
- **DataOps metrics**: run success rate, ETL duration, ingestion latency, throughput.
- **Model performance**: production version and F1, challenger against champion, data drift and label drift.

The **Client Portal** (Node-RED Dashboard 2.0, http://localhost:1880/dashboard) adds an end-user view with city air-quality
grades (`Bon / Moyen / Mauvais / Critique`), an interactive live XGBoost prediction form, active MLflow model accuracy
metrics, and per-container Docker CPU/RAM tracking across all 11 project services.

The **Data Catalog** (http://localhost:8090) lists datasets with their freshness and quality status, draws the Bronze →
Silver → Gold lineage graph from the sources to the dashboards, and shows the sensors on a map. **Adminer**
(http://localhost:8082) exposes PostgreSQL directly by Medallion schema (`bronze`, `silver`, `gold`, `public`).

Workflow failures across all Airflow DAGs (and automatic daily backfill triggers) are logged to `gold.platform_alerts`
and pushed via `ALERT_WEBHOOK_URL` (`ntfy.sh`, Slack, or Discord) or optional SMTP settings in `.env`.

## Historical replay and failure alerts

From the repository root, open Airflow and trigger `eayy_backfill_historique`.
Leave both dates blank for the rolling window (7 days by default). For a fixed
range, set both fields, for example `{"start_date":"2026-12-20","end_date":"2026-12-21"}`.
Use 1 to 30 completed UTC days within the provider's available history. Both
dates are included and override `days`. The check expects 48 hours per site in
this example. Existing hours are skipped. A second run should select
`historique_complet` if every requested hour was available and valid.

The shared failure callback logs to `gold.platform_alerts`. To receive Slack
notifications, configure your own `ALERT_WEBHOOK_URL` in the untracked
`.env` and recreate the Airflow services. The unit test mocks external delivery.

## Reproduce the MLflow comparison

Run `python -m src.mlops.benchmark` from the root after installing the ML
dependencies below. The default tracking server is http://localhost:5000.
Set `MLFLOW_TRACKING_URI` to override it, e.g. a local SQLite URI for offline tests.
Open **AQ-20-historical-benchmark** and compare the three runs. Each records
parameters, dataset hash, precision, recall, F1, ROC-AUC, confusion matrix and
model file. No registry aliases are changed.

[Recorded comparison](docs/benchmark.json) uses 2,304 training rows and 576
later test rows. With the parameters recorded there, F1 was 0.551 for
Isolation Forest, 0.892 for Random Forest and 0.971 for XGBoost. These runs
use different settings from the individual sandboxes. The shared loader adds
seeded spikes and derives labels from input thresholds. These scores measure
agreement with those labels, not performance on independently verified events.

## Verify a deployment

Run the usual Compose startup from the repository root for both new and existing
project volumes. Keep the original PostgreSQL credentials and volume names.

```sh
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.airflow.yml up -d --build
```

The one-shot `dataops-init` service waits for PostgreSQL over TCP and applies
`03_dataops.sql` in one transaction before Grafana starts. It creates the Gold
schema if missing and refreshes the `gold.aq_daily_stream` view without changing
measurement rows. Exit code 0 is expected. Airflow installs `aq_task_metrics`,
`aq_run_metrics` and `aq_daily_runs` after its own migration.

If the job fails, inspect `docker compose --env-file .env -f docker/docker-compose.yml logs dataops-init`.
Older databases must already have the project measurement table with
`processed_at`, `timestamp`, `status` and `is_anomaly`. Resolve any schema or
credential mismatch and repeat startup. Do not delete volumes to apply the view.

To test this upgrade separately, run `python scripts/test_dataops_upgrade.py`.
It uses a disposable PostgreSQL container with no project volumes or host ports.

Enable and trigger `eayy_etl_spark_pg`. After a successful batch with live
measurements, run `python scripts/check_deployment.py` from the root. This
checks Compose configuration, MLflow, Grafana, Airflow, API scoring and
nonempty SQL views. Confirm the two daily tables in **AQ - Metriques DataOps**.
Rates use finished runs only. Retries count attempts after the first one.
Daily totals use UTC calendar days touched by the selected interval. Stream
latency uses processing time minus event time for active readings only.
Demo and backfill data do not populate the live panels.

## Tests

```bash
python -m pip install pandas scikit-learn xgboost joblib mlflow fastapi requests sqlalchemy
python -m unittest discover -s tests
python scripts/test_pipeline_e2e.py     # needs the API running; set AIRQUALITY_API_URL if it is not on port 8001
```

## Repository layout

```
dags/                  Airflow DAGs
data/historical/       Shared historical dataset
docker/                Compose files, Dockerfiles, PostgreSQL schema, Grafana provisioning
docs/rapport/          Technical report (LaTeX, compiled PDF)
models/production/     Promoted champion and its manifest
scripts/               Demo data, dashboard generator, end-to-end test
src/catalog/           Data Catalog (FastAPI) and client overview API
src/etl/               Parallel collector, Medallion Spark ETL, historical backfill, API monitor, alerts
src/ml/                Prediction API and champion comparator
src/mlops/             Airflow operators, sensors, training log
src/nodered/           Client Dashboard 2.0 (Node-RED flows and settings)
src/sandboxes/         XGBoost, Isolation Forest and autoencoder sandboxes
```

## Troubleshooting

- **`.env` not found**: copy `.env.example` to `.env` at the project root.
- **Empty catalog**: trigger `catalog_metadata_ingestion` in Airflow.
- **"No data" in the model dashboard**: run the seed script, then trigger `daily_air_quality_pipeline`.
- **Port already in use**: stop the program using it, or change the left side of the port mapping in the Compose file.
- **Start again from a clean database**: `docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.airflow.yml down -v`
  (this deletes the data volumes).

## Documentation

The technical report is in `docs/rapport/` (`main.pdf`, LaTeX sources for Overleaf) and the project plan in
`PROJECT_PLAN.md`.

## Team

Youness Achakroun, Ali El Mouden, Said DADA.
