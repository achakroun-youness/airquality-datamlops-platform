"""
DAG quotidien : qualité de l'air (DataOps / MLOps)

Extract -> Validate -> Train -> Evaluate -> (Deploy if better | End)

Adapté au schéma existant : table `air_quality_measurements`
(sensor_id, timestamp, pm2_5, pm10, no2, o3, temperature, humidity, is_anomaly...).
La connexion PostgreSQL utilise les mêmes variables d'environnement que
spark_consumer.py (POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER,
POSTGRES_PASSWORD), fournies via ../.env.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
MEASUREMENTS_TABLE = "air_quality_measurements"
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MLFLOW_EXPERIMENT = "air_quality_anomaly"
MODEL_NAME = "air_quality_anomaly_model"
PRODUCTION_ALIAS = "production"
FASTAPI_RELOAD_URL = os.getenv("FASTAPI_RELOAD_URL", "http://fastapi_server:8000/models/reload")

DATA_DIR = "/tmp/airquality"
LOOKBACK_DAYS = 7
MIN_ROWS = 100
MAX_NULL_RATIO = 0.10

# Aligné sur sandbox_xgboost et FastAPI : utilise les 6 mesures capteurs.
FEATURES = ["pm2_5", "pm10", "no2", "o3", "temperature", "humidity"]
POLLUTANTS = ["pm2_5", "pm10", "no2", "o3"]


def _engine():
    from sqlalchemy import create_engine

    url = "postgresql+psycopg2://{u}:{p}@{h}:{port}/{db}".format(
        u=os.environ["POSTGRES_USER"],
        p=os.environ["POSTGRES_PASSWORD"],
        h=os.getenv("POSTGRES_HOST", "postgres_db"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.environ["POSTGRES_DB"],
    )
    return create_engine(url)


def notify_failure(context: dict) -> None:
    """Callback d'échec : à remplacer par un envoi Slack / email."""
    ti = context["task_instance"]
    log.error("ECHEC tâche=%s dag=%s date=%s", ti.task_id, ti.dag_id, context["ds"])


# --------------------------------------------------------------------------
# Tâches
# --------------------------------------------------------------------------
def extract_sensor_data(**context) -> str:
    os.makedirs(DATA_DIR, exist_ok=True)
    sql = f"""
        SELECT sensor_id, timestamp, pm2_5, pm10, no2, o3,
               temperature, humidity, is_anomaly
        FROM {MEASUREMENTS_TABLE}
        WHERE timestamp >= NOW() - INTERVAL '{LOOKBACK_DAYS} days'
    """
    df = pd.read_sql(sql, _engine())
    path = f"{DATA_DIR}/raw_{context['ds_nodash']}.csv"
    df.to_csv(path, index=False)
    log.info("Extraction : %d lignes -> %s", len(df), path)
    return path


def validate_quality(ti, **context) -> str:
    path = ti.xcom_pull(task_ids="extract_sensor_data")
    df = pd.read_csv(path, parse_dates=["timestamp"])

    if len(df) < MIN_ROWS:
        raise ValueError(f"Pas assez de données : {len(df)} < {MIN_ROWS}")

    null_ratio = df[POLLUTANTS].isna().mean().max()
    if null_ratio > MAX_NULL_RATIO:
        raise ValueError(f"Trop de valeurs manquantes : {null_ratio:.1%}")

    before = len(df)
    df = df.dropna(subset=POLLUTANTS)
    df = df[(df[POLLUTANTS] >= 0).all(axis=1)]
    df = df[df["pm10"] >= df["pm2_5"]]
    # L'API Open-Meteo renvoie la même valeur "current" pendant ~15 min :
    # on supprime les doublons exacts par capteur.
    df = df.drop_duplicates(subset=["sensor_id"] + POLLUTANTS + ["temperature", "humidity"])
    log.info("Validation OK : %d -> %d lignes", before, len(df))

    if df["is_anomaly"].nunique() < 2:
        raise ValueError(
            "Une seule classe dans is_anomaly : entraînement impossible "
            "(pas encore d'anomalies détectées sur la période)."
        )

    clean_path = f"{DATA_DIR}/clean_{context['ds_nodash']}.csv"
    df.to_csv(clean_path, index=False)
    return clean_path


def train_model(ti, **context) -> dict:
    import mlflow
    import mlflow.sklearn
    from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score
    from sklearn.model_selection import train_test_split
    from xgboost import XGBClassifier

    path = ti.xcom_pull(task_ids="validate_quality")
    df = pd.read_csv(path, parse_dates=["timestamp"])
    df = df.dropna(subset=FEATURES)

    X, y = df[FEATURES], df["is_anomaly"].astype(int)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    pos_count = max(1, int(y_train.sum()))
    neg_count = int(len(y_train) - pos_count)
    scale_pos_weight = float(neg_count / pos_count)

    params = {
        "n_estimators": 120,
        "max_depth": 4,
        "learning_rate": 0.05,
        "scale_pos_weight": scale_pos_weight,
        "random_state": 42,
        "eval_metric": "logloss",
    }

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(MLFLOW_EXPERIMENT)

    with mlflow.start_run(run_name=f"xgb_{context['ds']}") as run:
        model = XGBClassifier(**params).fit(X_train, y_train)
        probs = model.predict_proba(X_test)[:, 1]
        pred = (probs > 0.5).astype(int)
        metrics = {
            "accuracy": float(accuracy_score(y_test, pred)),
            "f1": float(f1_score(y_test, pred, zero_division=0)),
            "precision": float(precision_score(y_test, pred, zero_division=0)),
            "recall": float(recall_score(y_test, pred, zero_division=0)),
            "roc_auc": float(roc_auc_score(y_test, probs)),
        }
        mlflow.set_tag("algorithm", "xgboost_classifier")
        mlflow.log_params(params)
        mlflow.log_param("n_rows", len(df))
        mlflow.log_param("features", ",".join(FEATURES))
        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(model, artifact_path="model")
        log.info("Run %s : %s", run.info.run_id, metrics)

    return {"run_id": run.info.run_id, "f1": metrics["f1"], "accuracy": metrics["accuracy"]}


def evaluate_model(ti, **context) -> str:
    import mlflow
    from mlflow.tracking import MlflowClient

    new = ti.xcom_pull(task_ids="train_model")
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    client = MlflowClient()

    try:
        prod = client.get_model_version_by_alias(MODEL_NAME, PRODUCTION_ALIAS)
        prod_f1 = client.get_run(prod.run_id).data.metrics.get("f1", 0.0)
    except Exception:
        log.info("Aucun modèle en production : déploiement du premier modèle")
        return "deploy_model"

    log.info("F1 nouveau=%.4f | F1 production=%.4f", new["f1"], prod_f1)
    return "deploy_model" if new["f1"] > prod_f1 else "end"


def deploy_model(ti, **context) -> None:
    import mlflow
    from mlflow.tracking import MlflowClient

    new = ti.xcom_pull(task_ids="train_model")
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    client = MlflowClient()

    version = mlflow.register_model(f"runs:/{new['run_id']}/model", MODEL_NAME)
    client.set_registered_model_alias(MODEL_NAME, PRODUCTION_ALIAS, version.version)
    log.info("Modèle %s v%s -> alias '%s'", MODEL_NAME, version.version, PRODUCTION_ALIAS)

    # Prévenir l'API FastAPI pour qu'elle charge immédiatement le nouveau modèle
    import requests

    try:
        resp = requests.post(FASTAPI_RELOAD_URL, timeout=60)
        resp.raise_for_status()
        log.info("FastAPI rechargée : %s", resp.json())
    except Exception as err:
        log.warning("Rechargement FastAPI impossible (%s) : le modèle sera chargé au prochain démarrage.", err)


# --------------------------------------------------------------------------
# DAG
# --------------------------------------------------------------------------
default_args = {
    "owner": "equipe-miae",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="daily_air_quality_pipeline",
    description="Extract -> Validate -> Train -> Evaluate -> Deploy if better",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "mlops", "air-quality"],
) as dag:

    extract = PythonOperator(task_id="extract_sensor_data", python_callable=extract_sensor_data)
    validate = PythonOperator(task_id="validate_quality", python_callable=validate_quality)
    train = PythonOperator(task_id="train_model", python_callable=train_model)
    evaluate = BranchPythonOperator(task_id="evaluate_model", python_callable=evaluate_model)
    deploy = PythonOperator(task_id="deploy_model", python_callable=deploy_model)
    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    extract >> validate >> train >> evaluate
    evaluate >> deploy >> end
    evaluate >> end
