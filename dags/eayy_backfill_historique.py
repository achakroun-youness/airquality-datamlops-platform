"""
DAG Airflow (equipe EAYY) : Backfill historique automatique en architecture Medallion (Phase 2, Tache 3).

Chaque jour (`@daily`, ou declenchement manuel avec parametre `days`), il verifie si
des heures historiques manquent sur les 10 sites marocains :

    verifier_trous_historiques
       ├── (trous detectes) -> notifier_backfill_auto
       │                           -> [bronze_backfill_nord, bronze_backfill_sud]
       │                           -> silver_backfill_nettoyer
       │                           -> gold_backfill_journalier
       │                           -> controler_couches_pg
       └── (aucun trou)     -> historique_complet

Le code metier est dans `src/etl/backfill_maroc.py`.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

from src.etl.backfill_window import resolve_window
from src.etl.alertes import alerte_echec_airflow, envoyer_alerte
from src.etl.backfill_maroc import detecter_trous_historiques

default_args = {
    "owner": "equipe-miae",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alerte_echec_airflow,
}


def choisir_branche_backfill(ti, params, **context) -> str:
    days = int(params.get("days", 7))
    window = resolve_window(days, params.get("start_date"), params.get("end_date"))
    report = detecter_trous_historiques(days=days, window=window)
    ti.xcom_push(key="gap_report", value=report)
    return "notifier_backfill_auto" if report["has_gaps"] else "historique_complet"


def notifier_backfill(ti, **context) -> None:
    report = ti.xcom_pull(task_ids="verifier_trous_historiques", key="gap_report") or {}
    total = report.get("total_missing_hours", 0)
    sites = report.get("sites_with_gaps", {})
    days = report.get("days", 7)
    details = ", ".join(f"{s}: {n}h" for s, n in sorted(sites.items()))
    envoyer_alerte(
        source="airflow:eayy_backfill_historique",
        severity="INFO",
        title=f"Backfill historique automatique ({total}h manquantes)",
        message=(
            f"{total} heure(s) historique(s) manquante(s) detectee(s) sur {len(sites)} site(s) "
            f"(fenetre={days}j). Rattrapage Medallion (Bronze -> Silver -> Gold) lance sans doublon."
        ),
        details=details,
    )


with DAG(
    dag_id="eayy_backfill_historique",
    description="Verification quotidienne des trous -> notification + Bronze -> Silver -> Gold sans doublon",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param(None, type=["null", "string"], format="date"),
        "end_date": Param(None, type=["null", "string"], format="date"),
        "days": Param(
            7,
            type="integer",
            minimum=1,
            maximum=30,
            description="Fenetre de jours historiques a verifier et rattraper (1 a 30).",
        )
    },
    tags=["eayy", "backfill", "medallion", "etl"],
) as dag:

    verifier_trous_historiques = BranchPythonOperator(
        task_id="verifier_trous_historiques",
        python_callable=choisir_branche_backfill,
    )

    historique_complet = EmptyOperator(task_id="historique_complet")

    notifier_backfill_auto = PythonOperator(
        task_id="notifier_backfill_auto",
        python_callable=notifier_backfill,
    )

    # Pass dates as data, never interpolate user input into a shell command.
    window_env = {
        "BF_START_DATE": "{{ params.start_date or '' }}",
        "BF_END_DATE": "{{ params.end_date or '' }}",
    }

    # Couche BRONZE (en parallele Nord / Sud)
    bronze_backfill_nord = BashOperator(
        task_id="bronze_backfill_nord",
        env=window_env, append_env=True,
        bash_command=(
            "python /opt/airflow/src/etl/backfill_maroc.py "
            "--stage bronze --zone nord --days {{ params.days }} --batch-id bf_{{ ts_nodash }}"
        ),
    )

    bronze_backfill_sud = BashOperator(
        task_id="bronze_backfill_sud",
        env=window_env, append_env=True,
        bash_command=(
            "python /opt/airflow/src/etl/backfill_maroc.py "
            "--stage bronze --zone sud --days {{ params.days }} --batch-id bf_{{ ts_nodash }}"
        ),
    )

    # Couche SILVER (nettoyage, bornes physiques, dedoublonnage horaire, regles OMS)
    silver_backfill_nettoyer = BashOperator(
        task_id="silver_backfill_nettoyer",
        env=window_env, append_env=True,
        bash_command=(
            "python /opt/airflow/src/etl/backfill_maroc.py "
            "--stage silver --days {{ params.days }} --batch-id bf_{{ ts_nodash }}"
        ),
    )

    # Couche GOLD (synthese journaliere + indice Bon/Moyen/Mauvais/Critique)
    gold_backfill_journalier = BashOperator(
        task_id="gold_backfill_journalier",
        env=window_env, append_env=True,
        bash_command="python /opt/airflow/src/etl/backfill_maroc.py --stage gold --days {{ params.days }}",
    )

    controler_couches_pg = BashOperator(
        task_id="controler_couches_pg",
        bash_command="python /opt/airflow/src/etl/traitement_spark.py --verify-only",
    )

    verifier_trous_historiques >> historique_complet
    (
        verifier_trous_historiques
        >> notifier_backfill_auto
        >> [bronze_backfill_nord, bronze_backfill_sud]
        >> silver_backfill_nettoyer
        >> gold_backfill_journalier
        >> controler_couches_pg
    )
