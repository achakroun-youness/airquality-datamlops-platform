"""
DAG Airflow (equipe EAYY) : ETL Spark a base de regles + controle qualite.

verifier_kafka_raw -> executer_etl_spark -> controler_table_pg -> controle_qualite

Le code metier est dans `src/etl/traitement_spark.py`. Aucune prediction ML ici :
les anomalies sont detectees par les regles OMS.
Si la qualite du dernier lot est CRITIQUE, `controle_qualite` echoue et
declenche `alerte_echec` (alerte Airflow).
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor

from src.etl.traitement_spark import verifier_nouveaux_messages

log = logging.getLogger(__name__)


def alerte_echec(context: dict) -> None:
    ti = context["task_instance"]
    log.error("ALERTE : echec tache=%s dag=%s date=%s", ti.task_id, ti.dag_id, context["ds"])


default_args = {
    "owner": "equipe-miae",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alerte_echec,
}

with DAG(
    dag_id="eayy_etl_spark_pg",
    description="Kafka raw_data -> Spark (nettoyage + regles OMS + stats) -> PostgreSQL + controle qualite",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["eayy", "etl", "spark", "postgres", "qualite"],
) as dag:

    verifier_kafka_raw = PythonSensor(
        task_id="verifier_kafka_raw",
        python_callable=verifier_nouveaux_messages,
        poke_interval=15,
        timeout=120,
        mode="reschedule",
        soft_fail=True,
    )

    executer_etl_spark = BashOperator(
        task_id="executer_etl_spark",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py",
    )

    controler_table_pg = BashOperator(
        task_id="controler_table_pg",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --verify-only",
    )

    controle_qualite = BashOperator(
        task_id="controle_qualite",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --quality-check",
        retries=0,
    )

    verifier_kafka_raw >> executer_etl_spark >> controler_table_pg >> controle_qualite
