"""
Data Catalog simplifié (AQ-24) : ingestion automatique des métadonnées.

Exécuté toutes les heures par le DAG `catalog_metadata_ingestion`, ce script
remplit les tables `catalog_*` de PostgreSQL, lues par l'interface web
`src/catalog/app.py` :

    catalog_datasets         un jeu de données par ligne (table, topic, API, modèle, service)
    catalog_columns          colonnes des tables PostgreSQL, type et complétude
    catalog_lineage          lignée : source -> cible, avec le job qui fait la transformation
    catalog_sensors          capteurs déclarés (collecte) et observés (mesures)
    catalog_quality_history  historique de la qualité (lignes, complétude, fraîcheur, statut)

Ce qui est découvert automatiquement à chaque exécution :
- les tables PostgreSQL (information_schema) : colonnes, types, nombre de lignes,
  complétude par colonne, fraîcheur (dernière valeur d'une colonne horodatée) ;
- les topics Kafka et leur nombre de messages ;
- les capteurs : liste déclarée dans `src/etl/collecte_maroc.py` + capteurs observés
  dans `air_quality_measurements` (première/dernière mesure, taux d'anomalies) ;
- le modèle MLflow : versions et version portant l'alias `production` ;
- l'état du dernier run Airflow de chaque job de la lignée.

La lignée elle-même est déclarée ci-dessous (LINEAGE), à côté du code des jobs :
chaque exécution la réenregistre et signale les extrémités introuvables.

Usage : python -m src.catalog.ingestion
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODEL_NAME = os.getenv("CATALOG_MODEL_NAME", "air_quality_anomaly_model")

# ---------------------------------------------------------------------------
# Description des jeux de données connus
# ---------------------------------------------------------------------------
# name -> (type, système, description, propriétaire / job producteur,
#          colonnes critiques pour la complétude, seuil de fraîcheur en minutes)
KNOWN = {
    "api.open_meteo_air_quality": ("api_source", "Open-Meteo",
        "API publique de qualité de l'air (PM2.5, PM10, NO2, O3), interrogée pour 10 sites au Maroc.",
        "Open-Meteo", None, None),
    "api.open_meteo_forecast": ("api_source", "Open-Meteo",
        "API publique météo (température, humidité) pour les mêmes sites.",
        "Open-Meteo", None, None),
    "kafka.raw_data": ("kafka_topic", "Kafka",
        "Mesures brutes JSON au format du sujet (sensor_id, timestamp, location, measurements, status).",
        "eayy_etl_spark_pg", None, None),
    "kafka.processed_data": ("kafka_topic", "Kafka",
        "Mesures nettoyées et validées par l'ETL Spark (normales et anomalies).",
        "eayy_etl_spark_pg", None, None),
    "kafka.anomalies": ("kafka_topic", "Kafka",
        "Mesures en anomalie selon les règles OMS (pm2_5>35, pm10>50, no2>90, o3>120).",
        "eayy_etl_spark_pg", None, None),
    "postgres.bronze_air_quality_raw": ("pg_table", "PostgreSQL",
        "[BRONZE] Mesures brutes JSON et champs parses tels que recus de Kafka raw_data (avant nettoyage).",
        "eayy_etl_spark_pg", ["batch_id", "raw_payload"], 30),
    "postgres.air_quality_measurements": ("pg_table", "PostgreSQL",
        "[SILVER] Mesures propres par capteur, avec l'étiquette is_anomaly (règles OMS) : source d'entraînement.",
        "eayy_etl_spark_pg",
        ["sensor_id", "timestamp", "pm2_5", "pm10", "no2", "o3", "temperature", "humidity"], 30),
    "postgres.air_quality_batch_metrics": ("pg_table", "PostgreSQL",
        "[GOLD] Statistiques par capteur et par lot ETL (moyenne, médiane, min, pic, écart-type).",
        "eayy_etl_spark_pg", ["batch_id", "sensor_id", "record_count"], 30),
    "postgres.gold_air_quality_daily": ("pg_table", "PostgreSQL",
        "[GOLD] Synthèse journalière par capteur avec indice de qualité d'air (Bon/Moyen/Mauvais/Critique).",
        "eayy_etl_spark_pg", ["day", "sensor_id", "total_readings", "air_quality_grade"], 24 * 60),
    "postgres.data_quality_metrics": ("pg_table", "PostgreSQL",
        "[GOLD] Qualité des données par capteur et par lot ETL (complétude, validité, doublons, statut).",
        "eayy_etl_spark_pg", ["batch_id", "sensor_id", "raw_count", "clean_count", "status"], 30),
    "postgres.platform_alerts": ("pg_table", "PostgreSQL",
        "[GOLD] Journal centralisé des alertes (échecs de DAGs Airflow, qualité critique).",
        "eayy_etl_spark_pg", ["source", "severity", "title"], None),
    "postgres.etl_kafka_offsets": ("pg_table", "PostgreSQL",
        "Offsets Kafka déjà traités par l'ETL (reprise sans doublon).",
        "eayy_etl_spark_pg", None, 30),
    "postgres.model_training_runs": ("pg_table", "PostgreSQL",
        "Historique des entraînements quotidiens : métriques, champion, promotion.",
        "daily_air_quality_pipeline", ["mlflow_run_id", "f1"], 26 * 60),
    "mlflow.air_quality_anomaly_model": ("ml_model", "MLflow Registry",
        "Modèle XGBoost de détection d'anomalies ; la version servie porte l'alias 'production'.",
        "daily_air_quality_pipeline", None, None),
    "file.openaq_history_csv": ("file", "Dépôt Git",
        "Jeu historique partagé data/historical/openaq_history.csv (entraînement des sandboxes).",
        "équipe", None, None),
    "file.models_production": ("file", "Dépôt Git",
        "Champion choisi manuellement (models/production/) : modèle de repli de l'API.",
        "evaluate_champion.py", None, None),
    "service.fastapi_anomaly_api": ("service", "FastAPI",
        "API de prédiction temps réel /predict/anomaly (modèle MLflow, sinon fichier local, sinon règles).",
        "fastapi_server", None, None),
    "service.grafana_dashboards": ("service", "Grafana",
        "Tableaux de bord : qualité de l'air temps réel, performance ML, DataOps, qualité des données.",
        "grafana", None, None),
}

# Lignée : (source, cible, transformation, job Airflow ou composant)
LINEAGE = [
    ("api.open_meteo_air_quality", "kafka.raw_data", "collecte parallele Nord/Sud toutes les 10 min (collecte_maroc.py)", "eayy_etl_spark_pg"),
    ("api.open_meteo_forecast", "kafka.raw_data", "collecte parallele Nord/Sud toutes les 10 min (collecte_maroc.py)", "eayy_etl_spark_pg"),
    ("api.open_meteo_air_quality", "postgres.bronze_air_quality_raw", "backfill historique a la demande (backfill_maroc.py)", "eayy_backfill_historique"),
    ("kafka.raw_data", "postgres.bronze_air_quality_raw", "BRONZE : archivage brut sans filtre (traitement_spark.py --stage bronze)", "eayy_etl_spark_pg"),
    ("kafka.raw_data", "postgres.etl_kafka_offsets", "suivi des offsets consommés", "eayy_etl_spark_pg"),
    ("postgres.bronze_air_quality_raw", "postgres.air_quality_measurements", "SILVER : nettoyage, validation, règles OMS (--stage silver)", "eayy_etl_spark_pg"),
    ("postgres.bronze_air_quality_raw", "postgres.data_quality_metrics", "mesure de la qualité par lot (nulls, bornes, doublons)", "eayy_etl_spark_pg"),
    ("postgres.bronze_air_quality_raw", "kafka.processed_data", "publication des lignes propres", "eayy_etl_spark_pg"),
    ("postgres.bronze_air_quality_raw", "kafka.anomalies", "publication des anomalies", "eayy_etl_spark_pg"),
    ("postgres.air_quality_measurements", "postgres.air_quality_batch_metrics", "GOLD : statistiques par capteur et par lot (--stage gold)", "eayy_etl_spark_pg"),
    ("postgres.air_quality_measurements", "postgres.gold_air_quality_daily", "GOLD : synthèse journalière et indice qualité d'air (--stage gold)", "eayy_etl_spark_pg"),
    ("postgres.air_quality_measurements", "mlflow.air_quality_anomaly_model", "entraînement XGBoost, comparaison, promotion", "daily_air_quality_pipeline"),
    ("postgres.air_quality_measurements", "postgres.model_training_runs", "historique des entraînements", "daily_air_quality_pipeline"),
    ("mlflow.air_quality_anomaly_model", "service.fastapi_anomaly_api", "chargement de l'alias production (/models/reload)", "fastapi_server"),
    ("file.openaq_history_csv", "file.models_production", "sandboxes + choix manuel (evaluate_champion.py)", "sandboxes"),
    ("file.models_production", "service.fastapi_anomaly_api", "modèle de repli si MLflow est indisponible", "fastapi_server"),
    ("postgres.air_quality_measurements", "service.grafana_dashboards", "tableau de bord temps réel", "grafana"),
    ("postgres.data_quality_metrics", "service.grafana_dashboards", "qualité des données, DataOps", "grafana"),
    ("postgres.air_quality_batch_metrics", "service.grafana_dashboards", "statistiques par lot", "grafana"),
    ("postgres.gold_air_quality_daily", "service.grafana_dashboards", "indicateurs journaliers Gold", "grafana"),
    ("postgres.model_training_runs", "service.grafana_dashboards", "performance des modèles", "grafana"),
    ("postgres.platform_alerts", "service.grafana_dashboards", "journal des alertes critiques", "eayy_etl_spark_pg"),
]

TIMESTAMP_CANDIDATES = [
    "processed_at", "ingested_at", "batch_time", "trained_at",
    "checked_at", "alert_time", "updated_at", "timestamp",
]
COMPLETENESS_WARNING = 0.95
COMPLETENESS_CRITICAL = 0.80

DDL = [
    """
    CREATE TABLE IF NOT EXISTS catalog_datasets (
        name VARCHAR(150) PRIMARY KEY,
        kind VARCHAR(30) NOT NULL,
        system VARCHAR(50),
        description TEXT,
        owner VARCHAR(100),
        location TEXT,
        row_count BIGINT,
        last_data_at TIMESTAMP,
        freshness_minutes DOUBLE PRECISION,
        freshness_threshold_minutes INT,
        completeness DOUBLE PRECISION,
        quality_status VARCHAR(12),
        details TEXT,
        discovered BOOLEAN DEFAULT FALSE,
        ingested_at TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS catalog_columns (
        dataset_name VARCHAR(150) NOT NULL,
        column_name VARCHAR(150) NOT NULL,
        ordinal INT,
        data_type VARCHAR(80),
        is_nullable BOOLEAN,
        is_critical BOOLEAN DEFAULT FALSE,
        completeness DOUBLE PRECISION,
        PRIMARY KEY (dataset_name, column_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS catalog_lineage (
        source VARCHAR(150) NOT NULL,
        target VARCHAR(150) NOT NULL,
        transformation TEXT,
        job VARCHAR(100),
        job_last_state VARCHAR(20),
        job_last_run_at TIMESTAMP,
        valid BOOLEAN DEFAULT TRUE,
        PRIMARY KEY (source, target)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS catalog_sensors (
        sensor_id VARCHAR(50) PRIMARY KEY,
        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION,
        declared BOOLEAN DEFAULT FALSE,
        first_seen TIMESTAMP,
        last_seen TIMESTAMP,
        row_count BIGINT DEFAULT 0,
        anomaly_rate DOUBLE PRECISION,
        status VARCHAR(12),
        ingested_at TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS catalog_quality_history (
        id SERIAL PRIMARY KEY,
        dataset_name VARCHAR(150) NOT NULL,
        measured_at TIMESTAMP NOT NULL,
        row_count BIGINT,
        completeness DOUBLE PRECISION,
        freshness_minutes DOUBLE PRECISION,
        quality_status VARCHAR(12)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_catalog_quality_hist ON catalog_quality_history (dataset_name, measured_at DESC)",
]


def _engine():
    url = "postgresql+psycopg2://{u}:{p}@{h}:{port}/{db}".format(
        u=os.environ["POSTGRES_USER"],
        p=os.environ["POSTGRES_PASSWORD"],
        h=os.getenv("POSTGRES_HOST", "postgres_db"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.environ["POSTGRES_DB"],
    )
    return create_engine(url)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _statut(freshness: float | None, threshold: int | None, completeness: float | None) -> str:
    """OK / WARNING / CRITICAL à partir de la fraîcheur et de la complétude."""
    if freshness is None and completeness is None:
        return "INCONNU"
    status = "OK"
    if completeness is not None:
        if completeness < COMPLETENESS_CRITICAL:
            return "CRITICAL"
        if completeness < COMPLETENESS_WARNING:
            status = "WARNING"
    if threshold is not None:
        if freshness is None or freshness > 2 * threshold:
            return "CRITICAL"
        if freshness > threshold:
            status = "WARNING"
    return status


# ---------------------------------------------------------------------------
# Découverte
# ---------------------------------------------------------------------------
def decouvrir_postgres(conn) -> tuple[list[dict], list[dict]]:
    """Tables du schéma public (hors catalog_*) : colonnes, lignes, complétude, fraîcheur."""
    tables = [r[0] for r in conn.execute(text(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'public' AND table_type = 'BASE TABLE' "
        "AND table_name NOT LIKE 'catalog\\_%' ORDER BY table_name"
    ))]
    datasets, columns = [], []
    for table in tables:
        name = f"postgres.{table}"
        known = KNOWN.get(name)
        critical = set(known[4] or []) if known else set()
        cols = conn.execute(text(
            "SELECT column_name, data_type, is_nullable = 'YES', ordinal_position "
            "FROM information_schema.columns WHERE table_schema = 'public' AND table_name = :t "
            "ORDER BY ordinal_position"), {"t": table}).fetchall()

        # Une seule requête : nombre de lignes + valeurs non nulles par colonne
        counts = ", ".join(f'COUNT("{c[0]}")' for c in cols)
        row = conn.execute(text(f'SELECT COUNT(*), {counts} FROM "{table}"')).one()
        total = row[0]
        non_null = dict(zip([c[0] for c in cols], row[1:]))

        for col_name, dtype, nullable, ordinal in cols:
            columns.append({
                "dataset_name": name, "column_name": col_name, "ordinal": ordinal,
                "data_type": dtype, "is_nullable": nullable, "is_critical": col_name in critical,
                "completeness": (non_null[col_name] / total) if total else None,
            })

        if total == 0:
            completeness = None
        elif critical:
            cond = " AND ".join(f'"{c}" IS NOT NULL' for c in critical if c in non_null)
            complete_rows = conn.execute(text(f'SELECT COUNT(*) FROM "{table}" WHERE {cond}')).scalar()
            completeness = complete_rows / total
        else:
            completeness = sum(non_null.values()) / (total * len(cols))

        ts_col = next((c for c in TIMESTAMP_CANDIDATES if c in non_null), None)
        last_data_at = None
        if ts_col and total:
            last_data_at = conn.execute(text(f'SELECT MAX("{ts_col}") FROM "{table}"')).scalar()
        freshness = max(0.0, (_utcnow() - last_data_at).total_seconds() / 60) if last_data_at else None

        kind, system, desc, owner, _, threshold = known or (
            "pg_table", "PostgreSQL", "Table découverte automatiquement (non documentée).", None, None, None)
        datasets.append({
            "name": name, "kind": kind, "system": system, "description": desc, "owner": owner,
            "location": f"postgres_db:5432/{os.environ['POSTGRES_DB']}/public.{table}",
            "row_count": total, "last_data_at": last_data_at, "freshness_minutes": freshness,
            "freshness_threshold_minutes": threshold, "completeness": completeness,
            "quality_status": _statut(freshness, threshold, completeness),
            "details": f"colonne de fraîcheur : {ts_col}" if ts_col else None,
            "discovered": True,
        })
    log.info("PostgreSQL : %d tables découvertes", len(datasets))
    return datasets, columns


def decouvrir_kafka() -> list[dict]:
    """Topics Kafka (hors topics internes) et nombre de messages conservés."""
    try:
        from kafka import KafkaConsumer, TopicPartition

        consumer = KafkaConsumer(bootstrap_servers=[KAFKA_SERVER], request_timeout_ms=10000,
                                 api_version_auto_timeout_ms=10000)
    except Exception as err:
        log.warning("Kafka injoignable (%s) : topics non mis à jour.", err)
        return []
    datasets = []
    try:
        for topic in sorted(t for t in consumer.topics() if not t.startswith("_")):
            tps = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
            begin, end = consumer.beginning_offsets(tps), consumer.end_offsets(tps)
            messages = sum(end[tp] - begin[tp] for tp in tps)
            name = f"kafka.{topic}"
            kind, system, desc, owner, _, _ = KNOWN.get(name) or (
                "kafka_topic", "Kafka", "Topic découvert automatiquement (non documenté).", None, None, None)
            datasets.append({
                "name": name, "kind": kind, "system": system, "description": desc, "owner": owner,
                "location": f"{KAFKA_SERVER}/{topic}", "row_count": messages,
                "details": f"{len(tps)} partition(s)", "quality_status": "OK", "discovered": True,
            })
    finally:
        consumer.close()
    log.info("Kafka : %d topics découverts", len(datasets))
    return datasets


def decouvrir_mlflow() -> dict | None:
    """Modèle du Registry : nombre de versions et version en production."""
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "1")
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "10")
    try:
        import mlflow
        from mlflow.tracking import MlflowClient

        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        client = MlflowClient()
        versions = client.search_model_versions(f"name='{MODEL_NAME}'")
        details = f"{len(versions)} version(s)"
        last = None
        try:
            prod = client.get_model_version_by_alias(MODEL_NAME, "production")
            f1 = client.get_run(prod.run_id).data.metrics.get("f1")
            last = datetime.fromtimestamp(prod.creation_timestamp / 1000, timezone.utc).replace(tzinfo=None)
            details += f" ; production = v{prod.version}" + (f" (F1 {f1:.3f})" if f1 is not None else "")
        except Exception:
            details += " ; aucune version en production"
    except Exception as err:
        log.warning("MLflow injoignable (%s) : modèle non mis à jour.", err)
        return None
    return {"name": f"mlflow.{MODEL_NAME}", "row_count": len(versions), "last_data_at": last,
            "details": details, "location": f"{MLFLOW_TRACKING_URI} models:/{MODEL_NAME}",
            "quality_status": "OK" if "production = v" in details else "WARNING", "discovered": True}


def etat_jobs() -> dict[str, tuple[str, datetime | None]]:
    """Dernier état de chaque DAG Airflow de la lignée (si exécuté dans Airflow)."""
    states = {}
    try:
        from airflow.models import DagRun

        for job in {j for *_, j in LINEAGE}:
            runs = DagRun.find(dag_id=job)
            if runs:
                last = max(runs, key=lambda r: r.execution_date)
                end = last.end_date or last.start_date
                states[job] = (str(last.state), end.replace(tzinfo=None) if end else None)
    except Exception as err:  # exécuté hors d'Airflow : pas d'état des jobs
        log.info("État des jobs Airflow indisponible (%s).", err)
    return states


def capteurs(conn) -> list[dict]:
    declared = {}
    try:
        from src.etl.collecte_maroc import STATIONS_MAROC

        declared = {s["sensor_id"]: s for s in STATIONS_MAROC}
    except Exception as err:
        log.warning("Liste des capteurs déclarés indisponible (%s).", err)

    observed = {}
    exists = conn.execute(text("SELECT to_regclass('public.air_quality_measurements')")).scalar()
    if exists:
        for r in conn.execute(text(
            "SELECT sensor_id, AVG(latitude), AVG(longitude), MIN(timestamp), MAX(timestamp), "
            "COUNT(*), AVG(is_anomaly::int) FROM air_quality_measurements GROUP BY sensor_id"
        )):
            observed[r[0]] = r

    now = _utcnow()
    rows = []
    for sid in sorted(set(declared) | set(observed)):
        d, o = declared.get(sid), observed.get(sid)
        last_seen = o[4] if o else None
        if not o:
            status = "JAMAIS_VU"
        elif (now - last_seen).total_seconds() > 3600:
            status = "SILENCIEUX"
        else:
            status = "ACTIF"
        rows.append({
            "sensor_id": sid, "latitude": d["lat"] if d else o[1], "longitude": d["lon"] if d else o[2],
            "declared": d is not None, "first_seen": o[3] if o else None, "last_seen": last_seen,
            "row_count": o[5] if o else 0, "anomaly_rate": float(o[6]) if o else None,
            "status": status, "ingested_at": now,
        })
    return rows


# ---------------------------------------------------------------------------
# Écriture
# ---------------------------------------------------------------------------
def _upsert(conn, table: str, rows: list[dict], key: list[str]) -> None:
    if not rows:
        return
    cols = list(rows[0].keys())
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in key)
    sql = text(
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)}) "
        f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {updates}"
    )
    conn.execute(sql, rows)


def ingerer() -> dict:
    engine = _engine()
    now = _utcnow()
    try:
        with engine.begin() as conn:
            for ddl in DDL:
                conn.execute(text(ddl))

            pg_datasets, columns = decouvrir_postgres(conn)
            found = {d["name"]: d for d in pg_datasets}
            for d in decouvrir_kafka():
                found[d["name"]] = d
            model = decouvrir_mlflow()

            # Jeux de données déclarés (API, fichiers, services, modèle) + découverts
            datasets = []
            for name in sorted(set(KNOWN) | set(found)):
                kind, system, desc, owner, _, threshold = KNOWN.get(name) or (None,) * 6
                base = {
                    "name": name, "kind": kind, "system": system, "description": desc,
                    "owner": owner, "location": None, "row_count": None, "last_data_at": None,
                    "freshness_minutes": None, "freshness_threshold_minutes": threshold,
                    "completeness": None,
                    # sources externes, fichiers, services : déclarés, non mesurés
                    "quality_status": "INCONNU" if kind in ("pg_table", "kafka_topic", "ml_model") else "DÉCLARÉ",
                    "details": None,
                    "discovered": False, "ingested_at": now,
                }
                base.update({k: v for k, v in found.get(name, {}).items() if v is not None})
                if model and name == model["name"]:
                    base.update({k: v for k, v in model.items() if v is not None})
                if name.startswith(("postgres.", "kafka.")) and name not in found:
                    base["quality_status"] = "ABSENT"
                    base["details"] = "déclaré dans la lignée mais introuvable à l'ingestion"
                datasets.append(base)

            conn.execute(text("DELETE FROM catalog_columns"))
            _upsert(conn, "catalog_datasets", datasets, ["name"])
            if columns:
                conn.execute(text(
                    "INSERT INTO catalog_columns (dataset_name, column_name, ordinal, data_type, "
                    "is_nullable, is_critical, completeness) VALUES (:dataset_name, :column_name, "
                    ":ordinal, :data_type, :is_nullable, :is_critical, :completeness)"), columns)

            names = {d["name"] for d in datasets}
            states = etat_jobs()
            lineage = [{
                "source": s, "target": t, "transformation": tr, "job": job,
                "job_last_state": states.get(job, (None, None))[0],
                "job_last_run_at": states.get(job, (None, None))[1],
                "valid": s in names and t in names,
            } for s, t, tr, job in LINEAGE]
            conn.execute(text("DELETE FROM catalog_lineage"))
            _upsert(conn, "catalog_lineage", lineage, ["source", "target"])

            sensors = capteurs(conn)
            _upsert(conn, "catalog_sensors", sensors, ["sensor_id"])

            history = [{
                "dataset_name": d["name"], "measured_at": now, "row_count": d["row_count"],
                "completeness": d["completeness"], "freshness_minutes": d["freshness_minutes"],
                "quality_status": d["quality_status"],
            } for d in datasets if d["discovered"]]
            if history:
                conn.execute(text(
                    "INSERT INTO catalog_quality_history (dataset_name, measured_at, row_count, "
                    "completeness, freshness_minutes, quality_status) VALUES (:dataset_name, "
                    ":measured_at, :row_count, :completeness, :freshness_minutes, :quality_status)"),
                    history)
    finally:
        engine.dispose()

    summary = {
        "datasets": len(datasets), "discovered": sum(d["discovered"] for d in datasets),
        "columns": len(columns), "lineage_edges": len(lineage),
        "sensors": len(sensors), "non_ok": [d["name"] for d in datasets
                                             if d["quality_status"] not in ("OK", "INCONNU", "DÉCLARÉ")],
    }
    log.info("Catalogue mis à jour : %s", summary)
    return summary


if __name__ == "__main__":
    ingerer()
