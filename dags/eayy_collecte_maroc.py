"""
DAG Airflow (equipe EAYY) : collecte periodique de 10 sites Open-Meteo au Maroc
vers le topic Kafka `raw_data`. Le code metier est dans `src/etl/collecte_maroc.py`.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)


def alerte_echec(context: dict) -> None:
    ti = context["task_instance"]
    log.error("Echec tache=%s dag=%s date=%s", ti.task_id, ti.dag_id, context["ds"])


default_args = {
    "owner": "equipe-miae",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alerte_echec,
}

with DAG(
    dag_id="eayy_collecte_maroc_kafka",
    description="Collecte Open-Meteo (10 sites Maroc) -> Kafka raw_data",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["eayy", "maroc", "ingestion", "kafka"],
) as dag:

    collecter_openmeteo = BashOperator(
        task_id="collecter_openmeteo",
        bash_command="python /opt/airflow/src/etl/collecte_maroc.py",
    )
