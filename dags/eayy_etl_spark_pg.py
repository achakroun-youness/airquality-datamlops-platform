"""
DAG Airflow unifie (equipe EAYY) : Collecte Open-Meteo (parallele) + ETL Medallion (Bronze -> Silver -> Gold).

    collecter_maroc_nord (5 sites) ─┐
                                    ├─> verifier_kafka_raw -> bronze_ingester_brut -> silver_nettoyer_valider
    collecter_maroc_sud  (5 sites) ─┘                                                        │
                                                                                             ▼
                                                                                     controle_qualite (GATE)
                                                                                    ┌────────┴────────┐
                                                                                    ▼                 ▼
                                                                          gold_metriques_lot  gold_synthese_jour
                                                                                    └────────┬────────┘
                                                                                             ▼
                                                                                   controler_couches_pg

Les scripts metier restent separes dans `src/etl/collecte_maroc.py` et `src/etl/traitement_spark.py`.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor

from src.etl.alertes import alerte_echec_airflow
from src.etl.traitement_spark import verifier_nouveaux_messages

default_args = {
    "owner": "equipe-miae",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alerte_echec_airflow,
}

with DAG(
    dag_id="eayy_etl_spark_pg",
    description="Collecte parallele Maroc (Kafka) -> Bronze -> Silver (OMS) -> Gold & Qualite en parallele",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["eayy", "etl", "medallion", "spark", "kafka", "postgres", "qualite"],
) as dag:

    # 1) Collecte en parallele (Nord & Sud du Maroc -> Kafka raw_data)
    collecter_maroc_nord = BashOperator(
        task_id="collecter_maroc_nord",
        bash_command="python /opt/airflow/src/etl/collecte_maroc.py --zone nord",
    )

    collecter_maroc_sud = BashOperator(
        task_id="collecter_maroc_sud",
        bash_command="python /opt/airflow/src/etl/collecte_maroc.py --zone sud",
    )

    # 2) Backbone Medallion (sequentiel : chaque couche depend de la precedente)
    verifier_kafka_raw = PythonSensor(
        task_id="verifier_kafka_raw",
        python_callable=verifier_nouveaux_messages,
        poke_interval=10,
        timeout=120,
        mode="reschedule",
        soft_fail=True,
    )

    bronze_ingester_brut = BashOperator(
        task_id="bronze_ingester_brut",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --stage bronze --batch-id {{ ts_nodash }}",
    )

    silver_nettoyer_valider = BashOperator(
        task_id="silver_nettoyer_valider",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --stage silver --batch-id {{ ts_nodash }}",
    )

    # 3) Quality Gate avant Gold : si CRITIQUE, on bloque la publication Gold
    controle_qualite = BashOperator(
        task_id="controle_qualite",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --quality-check --batch-id {{ ts_nodash }}",
        retries=0,
    )

    # 4) Fan-out parallele Gold (lot + jour) apres validation qualite
    gold_metriques_lot = BashOperator(
        task_id="gold_metriques_lot",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --stage gold_batch --batch-id {{ ts_nodash }}",
    )

    gold_synthese_jour = BashOperator(
        task_id="gold_synthese_jour",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --stage gold_daily --batch-id {{ ts_nodash }}",
    )

    # 5) Controle final des compteurs Bronze / Silver / Gold
    controler_couches_pg = BashOperator(
        task_id="controler_couches_pg",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --verify-only",
    )

    [collecter_maroc_nord, collecter_maroc_sud] >> verifier_kafka_raw >> bronze_ingester_brut >> silver_nettoyer_valider
    silver_nettoyer_valider >> controle_qualite >> [gold_metriques_lot, gold_synthese_jour] >> controler_couches_pg
