"""
DAG Airflow : ingestion automatique des métadonnées dans le Data Catalog (AQ-24).

Toutes les heures, `src/catalog/ingestion.py` redécouvre les tables PostgreSQL,
les topics Kafka, les capteurs et le modèle MLflow, recalcule complétude et
fraîcheur, et réenregistre la lignée. L'interface web du catalogue
(service `data_catalog`, http://localhost:8090) lit ces tables.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)


def alerte_echec(context: dict) -> None:
    ti = context["task_instance"]
    log.error("Echec tache=%s dag=%s date=%s", ti.task_id, ti.dag_id, context["ds"])


def ingerer_metadonnees() -> dict:
    from src.catalog.ingestion import ingerer

    return ingerer()


with DAG(
    dag_id="catalog_metadata_ingestion",
    description="Data Catalog : tables, topics, capteurs, modèle, lignée, complétude, fraîcheur",
    default_args={"owner": "equipe-miae", "retries": 1, "retry_delay": timedelta(minutes=2),
                  "on_failure_callback": alerte_echec},
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["catalog", "metadata", "dataops"],
) as dag:
    PythonOperator(task_id="ingerer_metadonnees", python_callable=ingerer_metadonnees)
