"""
DAG quotidien : qualité de l'air (DataOps / MLOps)

    attendre_fin_etl ─┐
                      ├─> extract -> validate -> train -> evaluate ─┬─> deploy -> end ─> enregistrer_metriques
    attendre_donnees ─┘                                            └────────────> end

- Sensors (AQ-17) : `attendre_donnees_fraiches` vérifie que de nouvelles mesures
  sont arrivées et que le volume suffit ; `attendre_fin_etl` attend la fin du lot
  ETL Spark en cours (DAG `eayy_etl_spark_pg`).
- Opérateurs personnalisés MLflow (AQ-22, `src/mlops/mlflow_operators.py`) :
  entraînement + Tracking, comparaison champion / challenger, promotion dans le
  Model Registry (alias `production`) et rechargement de l'API FastAPI.
- `enregistrer_metriques` écrit l'historique des entraînements dans PostgreSQL
  (`model_training_runs`) pour le tableau de bord « Performance des modèles ».

Table source : `air_quality_measurements`, alimentée par l'ETL Spark.
Connexion PostgreSQL : POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER,
POSTGRES_PASSWORD, fournies via ../.env.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

from src.mlops.capteurs import donnees_disponibles, etl_termine
from src.mlops.mlflow_operators import (
    MLflowChampionChallengerOperator,
    MLflowPromoteModelOperator,
    MLflowTrainOperator,
)

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
MEASUREMENTS_TABLE = "air_quality_measurements"
MLFLOW_EXPERIMENT = "air_quality_anomaly"
MODEL_NAME = "air_quality_anomaly_model"
PRODUCTION_ALIAS = "production"
FASTAPI_RELOAD_URL = os.getenv("FASTAPI_RELOAD_URL", "http://fastapi_server:8000/models/reload")
ETL_DAG_ID = "eayy_etl_spark_pg"

DATA_DIR = "/tmp/airquality"
LOOKBACK_DAYS = 7
MIN_ROWS = 100
MAX_NULL_RATIO = 0.10
NEW_DATA_HOURS = 24
# Le challenger doit dépasser le F1 du champion de plus de cette marge.
MIN_F1_IMPROVEMENT = 0.0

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
        WHERE timestamp >= (NOW() AT TIME ZONE 'UTC') - INTERVAL '{LOOKBACK_DAYS} days'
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


def entrainer_xgboost(path: str) -> dict:
    """Logique ML du challenger, appelée par MLflowTrainOperator."""
    from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score
    from sklearn.model_selection import train_test_split
    from xgboost import XGBClassifier

    df = pd.read_csv(path, parse_dates=["timestamp"]).dropna(subset=FEATURES)
    X, y = df[FEATURES], df["is_anomaly"].astype(int)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    pos_count = max(1, int(y_train.sum()))
    scale_pos_weight = float((len(y_train) - pos_count) / pos_count)
    hyper = {
        "n_estimators": 120,
        "max_depth": 4,
        "learning_rate": 0.05,
        "scale_pos_weight": scale_pos_weight,
        "random_state": 42,
        "eval_metric": "logloss",
    }
    model = XGBClassifier(**hyper).fit(X_train, y_train)
    probs = model.predict_proba(X_test)[:, 1]
    pred = (probs > 0.5).astype(int)

    return {
        "model": model,
        "metrics": {
            "accuracy": accuracy_score(y_test, pred),
            "f1": f1_score(y_test, pred, zero_division=0),
            "precision": precision_score(y_test, pred, zero_division=0),
            "recall": recall_score(y_test, pred, zero_division=0),
            "roc_auc": roc_auc_score(y_test, probs),
        },
        "params": {**hyper, "algorithm": "xgboost_classifier", "n_rows": len(df),
                   "features": ",".join(FEATURES)},
        "tags": {"algorithm": "xgboost_classifier"},
    }


def enregistrer_metriques(ti, run_id: str, **context) -> None:
    from src.mlops.suivi_modele import enregistrer_run

    enregistrer_run(
        dag_run_id=run_id,
        model_name=MODEL_NAME,
        train=ti.xcom_pull(task_ids="train_model"),
        comparison=ti.xcom_pull(task_ids="evaluate_model", key="comparison"),
        deploy=ti.xcom_pull(task_ids="deploy_model"),
    )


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
    description="Sensors -> Extract -> Validate -> Train -> Evaluate -> Deploy if better",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "mlops", "air-quality"],
) as dag:

    attendre_donnees = PythonSensor(
        task_id="attendre_donnees_fraiches",
        python_callable=donnees_disponibles,
        op_kwargs={"table": MEASUREMENTS_TABLE, "lookback_days": LOOKBACK_DAYS,
                   "min_rows": MIN_ROWS, "new_data_hours": NEW_DATA_HOURS},
        mode="reschedule",
        poke_interval=300,
        timeout=2 * 60 * 60,
        soft_fail=True,  # pas de données du jour : on saute l'entraînement sans erreur
        retries=0,
    )
    attendre_etl = PythonSensor(
        task_id="attendre_fin_etl",
        python_callable=etl_termine,
        op_kwargs={"etl_dag_id": ETL_DAG_ID},
        mode="reschedule",
        poke_interval=60,
        timeout=30 * 60,
        retries=0,
    )

    extract = PythonOperator(task_id="extract_sensor_data", python_callable=extract_sensor_data)
    validate = PythonOperator(task_id="validate_quality", python_callable=validate_quality)
    train = MLflowTrainOperator(
        task_id="train_model",
        training_callable=entrainer_xgboost,
        data_path="{{ ti.xcom_pull(task_ids='validate_quality') }}",
        experiment_name=MLFLOW_EXPERIMENT,
        run_name="xgb_{{ ds }}",
    )
    evaluate = MLflowChampionChallengerOperator(
        task_id="evaluate_model",
        model_name=MODEL_NAME,
        alias=PRODUCTION_ALIAS,
        metric="f1",
        min_improvement=MIN_F1_IMPROVEMENT,
        train_task_id="train_model",
        promote_task_id="deploy_model",
        skip_task_id="end",
    )
    deploy = MLflowPromoteModelOperator(
        task_id="deploy_model",
        model_name=MODEL_NAME,
        alias=PRODUCTION_ALIAS,
        train_task_id="train_model",
        reload_url=FASTAPI_RELOAD_URL,
    )
    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")
    record = PythonOperator(task_id="enregistrer_metriques", python_callable=enregistrer_metriques)

    [attendre_donnees, attendre_etl] >> extract >> validate >> train >> evaluate
    evaluate >> deploy >> end
    evaluate >> end
    end >> record
