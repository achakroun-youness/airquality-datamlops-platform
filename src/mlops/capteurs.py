"""
Conditions des sensors Airflow du DAG d'entraînement quotidien (AQ-17).

Utilisées par des `PythonSensor` : chaque fonction renvoie True quand la
condition est remplie, False pour que le sensor réessaie plus tard.

    donnees_disponibles  de nouvelles mesures sont arrivées et le volume suffit
    etl_termine          aucun traitement ETL Spark (streaming par lots) n'est en cours
"""
from __future__ import annotations

import logging
import os

log = logging.getLogger(__name__)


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


def donnees_disponibles(
    table: str = "air_quality_measurements",
    lookback_days: int = 7,
    min_rows: int = 100,
    new_data_hours: int = 24,
) -> bool:
    """Vrai si la table a reçu des mesures depuis `new_data_hours` heures
    et contient au moins `min_rows` mesures sur les `lookback_days` derniers jours."""
    from sqlalchemy import text

    sql = text(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE timestamp >= (NOW() AT TIME ZONE 'UTC') - make_interval(days => :lookback))
                AS lignes_fenetre,
            COUNT(*) FILTER (WHERE processed_at >= (NOW() AT TIME ZONE 'UTC') - make_interval(hours => :recent))
                AS nouvelles_lignes,
            MAX(processed_at) AS derniere_mesure
        FROM {table}
        """
    )
    engine = _engine()
    try:
        with engine.connect() as conn:
            row = conn.execute(sql, {"lookback": lookback_days, "recent": new_data_hours}).one()
    finally:
        engine.dispose()

    ok = row.nouvelles_lignes > 0 and row.lignes_fenetre >= min_rows
    log.info(
        "%s : %d lignes sur %d j (min %d), %d nouvelles sur %d h, dernière mesure %s -> %s",
        table, row.lignes_fenetre, lookback_days, min_rows, row.nouvelles_lignes,
        new_data_hours, row.derniere_mesure, "PRÊT" if ok else "on attend",
    )
    return ok


def etl_termine(etl_dag_id: str = "eayy_etl_spark_pg") -> bool:
    """Vrai si aucune exécution du DAG ETL n'est en cours ou en file d'attente.

    L'ETL Spark tourne toutes les 10 minutes : on attend la fin du lot en cours
    pour entraîner sur des données complètes et ne pas lire une table en cours
    d'écriture.
    """
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState

    en_cours = DagRun.find(dag_id=etl_dag_id, state=DagRunState.RUNNING)
    en_file = DagRun.find(dag_id=etl_dag_id, state=DagRunState.QUEUED)
    if en_cours or en_file:
        log.info(
            "ETL '%s' en cours (%s) : on attend la fin du traitement.",
            etl_dag_id, ", ".join(r.run_id for r in en_cours + en_file),
        )
        return False
    log.info("Aucun traitement '%s' en cours.", etl_dag_id)
    return True
