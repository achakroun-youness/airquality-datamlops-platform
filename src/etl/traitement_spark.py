"""
Traitement ETL PySpark en architecture Medallion (Bronze -> Silver -> Gold) — equipe EAYY.

Etapes :
   1. BRONZE (`--stage bronze`) : Kafka `raw_data` -> `bronze_air_quality_raw` (brut, sans filtre)
                                  + mise a jour securisee de `etl_kafka_offsets`.
   2. SILVER (`--stage silver`) : `bronze_air_quality_raw` -> inspection (nulls, bornes, doublons)
                                  -> nettoyage + imputation meteo -> regles OMS (`is_anomaly`)
                                  -> `air_quality_measurements` + Kafka (`processed_data`, `anomalies`)
                                  + `data_quality_metrics`.
   3. GOLD   (`--stage gold`)   : `air_quality_measurements` -> statistiques par lot
                                  (`air_quality_batch_metrics`) + resume journalier
                                  (`gold_air_quality_daily` avec indice Bon/Moyen/Mauvais/Critique).
   4. QUALITE (`--quality-check`) : verifie le lot et declenche une alerte en cas de CRITIQUE.

Modes CLI :
   python traitement_spark.py --stage bronze --batch-id 20261224T180000
   python traitement_spark.py --stage silver --batch-id 20261224T180000
   python traitement_spark.py --stage gold   --batch-id 20261224T180000
   python traitement_spark.py --stage all
   python traitement_spark.py --quality-check [--batch-id ...]
   python traitement_spark.py --verify-only
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from datetime import datetime, timezone

from kafka import KafkaConsumer, TopicPartition
from sqlalchemy import create_engine, text

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw_data")
KAFKA_PROCESSED_TOPIC = os.getenv("KAFKA_PROCESSED_TOPIC", "processed_data")
KAFKA_ANOMALIES_TOPIC = os.getenv("KAFKA_ANOMALIES_TOPIC", "anomalies")

# ---------------------------------------------------------------------------
# Regles metier & seuils qualite
# ---------------------------------------------------------------------------
POLLUTANTS = ["pm2_5", "pm10", "no2", "o3"]
SEUILS_OMS = {"pm2_5": 35.0, "pm10": 50.0, "no2": 90.0, "o3": 120.0}

BORNES_PHYSIQUES = {
    "pm2_5": (0.0, 1000.0),
    "pm10": (0.0, 2000.0),
    "no2": (0.0, 1000.0),
    "o3": (0.0, 600.0),
    "temperature": (-20.0, 60.0),
    "humidity": (0.0, 100.0),
}

SEUIL_COMPLETUDE_WARNING = 0.90
SEUIL_VALIDITE_CRITIQUE = 0.80
SEUIL_TAUX_ANOMALIE_WARNING = 0.50
SEUIL_FRAICHEUR_MINUTES = 30

BATCH_ID_RE = re.compile(r"^[A-Za-z0-9T_\-]{1,40}$")


# ---------------------------------------------------------------------------
# PostgreSQL & DDL Medallion
# ---------------------------------------------------------------------------
def _pg_config() -> tuple[str, str, str, str]:
    pg_host = os.getenv("POSTGRES_HOST", "postgres_db")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    pg_db = os.environ["POSTGRES_DB"]
    pg_user = os.environ["POSTGRES_USER"]
    pg_password = os.environ["POSTGRES_PASSWORD"]
    sa_url = f"postgresql+psycopg2://{pg_user}:{pg_password}@{pg_host}:{pg_port}/{pg_db}"
    jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}"
    return pg_user, pg_password, jdbc_url, sa_url


def _engine():
    return create_engine(_pg_config()[3])


DDL_TABLES = [
    """
    CREATE TABLE IF NOT EXISTS etl_kafka_offsets (
        topic VARCHAR(100) NOT NULL,
        partition_id INT NOT NULL,
        next_offset BIGINT NOT NULL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (topic, partition_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bronze_air_quality_raw (
        id SERIAL PRIMARY KEY,
        batch_id VARCHAR(40) NOT NULL,
        kafka_partition INT,
        kafka_offset BIGINT,
        raw_payload TEXT NOT NULL,
        sensor_id VARCHAR(50),
        raw_timestamp VARCHAR(64),
        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION,
        pm2_5 DOUBLE PRECISION,
        pm10 DOUBLE PRECISION,
        no2 DOUBLE PRECISION,
        o3 DOUBLE PRECISION,
        temperature DOUBLE PRECISION,
        humidity DOUBLE PRECISION,
        status VARCHAR(30),
        ingested_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC')
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_bronze_batch ON bronze_air_quality_raw (batch_id)",
    "ALTER TABLE air_quality_measurements ADD COLUMN IF NOT EXISTS batch_id VARCHAR(40)",
    "ALTER TABLE air_quality_measurements ADD COLUMN IF NOT EXISTS anomaly_rules VARCHAR(100)",
    "CREATE INDEX IF NOT EXISTS idx_measurements_batch ON air_quality_measurements (batch_id)",
    """
    CREATE TABLE IF NOT EXISTS air_quality_batch_metrics (
        id SERIAL PRIMARY KEY,
        sensor_id VARCHAR(50) NOT NULL,
        batch_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        record_count INT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold_air_quality_daily (
        day DATE NOT NULL,
        sensor_id VARCHAR(50) NOT NULL,
        total_readings INT NOT NULL,
        anomaly_count INT NOT NULL DEFAULT 0,
        anomaly_rate DOUBLE PRECISION,
        avg_pm2_5 DOUBLE PRECISION,
        median_pm2_5 DOUBLE PRECISION,
        max_pm2_5 DOUBLE PRECISION,
        avg_pm10 DOUBLE PRECISION,
        max_pm10 DOUBLE PRECISION,
        avg_no2 DOUBLE PRECISION,
        avg_o3 DOUBLE PRECISION,
        avg_temperature DOUBLE PRECISION,
        avg_humidity DOUBLE PRECISION,
        air_quality_grade VARCHAR(16) NOT NULL,
        updated_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
        PRIMARY KEY (day, sensor_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS data_quality_metrics (
        id SERIAL PRIMARY KEY,
        batch_id VARCHAR(40) NOT NULL,
        batch_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        sensor_id VARCHAR(50) NOT NULL,
        raw_count INT NOT NULL,
        null_count INT NOT NULL,
        meteo_null_count INT NOT NULL,
        invalid_count INT NOT NULL,
        duplicate_count INT NOT NULL,
        clean_count INT NOT NULL,
        anomaly_count INT NOT NULL,
        completeness_rate DOUBLE PRECISION,
        validity_rate DOUBLE PRECISION,
        anomaly_rate DOUBLE PRECISION,
        status VARCHAR(10) NOT NULL,
        issues TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS platform_alerts (
        id SERIAL PRIMARY KEY,
        alert_time TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
        source VARCHAR(100) NOT NULL,
        severity VARCHAR(16) NOT NULL,
        title VARCHAR(200) NOT NULL,
        message TEXT NOT NULL,
        details TEXT
    )
    """,
]

DDL_VIEWS = [
    "CREATE SCHEMA IF NOT EXISTS bronze",
    "CREATE SCHEMA IF NOT EXISTS silver",
    "CREATE SCHEMA IF NOT EXISTS gold",
    "CREATE OR REPLACE VIEW bronze.raw_measurements AS SELECT * FROM public.bronze_air_quality_raw",
    "CREATE OR REPLACE VIEW silver.clean_measurements AS SELECT * FROM public.air_quality_measurements",
    "CREATE OR REPLACE VIEW silver.anomalies AS SELECT * FROM public.air_quality_measurements WHERE is_anomaly = TRUE",
    "CREATE OR REPLACE VIEW gold.batch_metrics AS SELECT * FROM public.air_quality_batch_metrics",
    "CREATE OR REPLACE VIEW gold.daily_summary AS SELECT * FROM public.gold_air_quality_daily",
    "CREATE OR REPLACE VIEW gold.data_quality AS SELECT * FROM public.data_quality_metrics",
    "CREATE OR REPLACE VIEW gold.platform_alerts AS SELECT * FROM public.platform_alerts",
]

STAT_COLUMNS = [
    "batch_id VARCHAR(40)",
    "anomaly_count INT DEFAULT 0",
    "avg_temperature DOUBLE PRECISION",
    "avg_humidity DOUBLE PRECISION",
]
for _p in POLLUTANTS:
    for _s in ["avg", "median", "min", "peak", "std"]:
        STAT_COLUMNS.append(f"{_s}_{_p} DOUBLE PRECISION")


def _ensure_tables(engine) -> None:
    with engine.begin() as conn:
        for ddl in DDL_TABLES:
            conn.execute(text(ddl))
        for col_def in STAT_COLUMNS:
            conn.execute(text(f"ALTER TABLE air_quality_batch_metrics ADD COLUMN IF NOT EXISTS {col_def}"))
        for view_ddl in DDL_VIEWS:
            conn.execute(text(view_ddl))


def _sanitize_batch_id(batch_id: str | None) -> str:
    raw = (batch_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")).strip()
    bid = re.sub(r"[^A-Za-z0-9T_\-]", "_", raw)[:40]
    if not bid or not BATCH_ID_RE.match(bid):
        raise ValueError(f"batch_id invalide : {batch_id!r}")
    return bid


def _load_saved_offsets(engine, topic: str) -> dict[str, int]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT partition_id, next_offset FROM etl_kafka_offsets WHERE topic = :t"), {"t": topic}
        ).fetchall()
    return {str(r[0]): int(r[1]) for r in rows}


def _save_offsets(engine, topic: str, end_map: dict[str, int]) -> None:
    with engine.begin() as conn:
        for p_key, next_off in end_map.items():
            conn.execute(
                text(
                    """
                    INSERT INTO etl_kafka_offsets (topic, partition_id, next_offset, updated_at)
                    VALUES (:topic, :pid, :off, CURRENT_TIMESTAMP)
                    ON CONFLICT (topic, partition_id)
                    DO UPDATE SET next_offset = EXCLUDED.next_offset, updated_at = CURRENT_TIMESTAMP
                    """
                ),
                {"topic": topic, "pid": int(p_key), "off": int(next_off)},
            )


def _insert_rows(engine, table: str, rows: list[dict]) -> None:
    if not rows:
        return
    cols = list(rows[0].keys())
    sql = text(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)})")
    with engine.begin() as conn:
        conn.execute(sql, rows)


def _build_spark(app_name: str):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.ivy", "/tmp/.ivy2")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------
def _get_topic_ranges(topic: str, saved_offsets: dict[str, int]):
    consumer = KafkaConsumer(bootstrap_servers=[KAFKA_SERVER], request_timeout_ms=10000)
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            return None, None, False
        tps = [TopicPartition(topic, p) for p in sorted(partitions)]
        beginning = consumer.beginning_offsets(tps)
        ending = consumer.end_offsets(tps)

        start_map, end_map, has_new = {}, {}, False
        for tp in tps:
            p_key = str(tp.partition)
            beg_off, end_off = int(beginning[tp]), int(ending[tp])
            start_off = min(max(beg_off, int(saved_offsets.get(p_key, beg_off))), end_off)
            start_map[p_key], end_map[p_key] = start_off, end_off
            has_new = has_new or end_off > start_off
        return start_map, end_map, has_new
    finally:
        consumer.close()


def verifier_nouveaux_messages() -> bool:
    """Sensor Airflow : True s'il reste des messages non traites dans `raw_data`."""
    engine = _engine()
    try:
        _ensure_tables(engine)
        saved = _load_saved_offsets(engine, KAFKA_RAW_TOPIC)
    finally:
        engine.dispose()
    start_map, end_map, has_new = _get_topic_ranges(KAFKA_RAW_TOPIC, saved)
    log.info("Kafka '%s' : start=%s end=%s nouveaux=%s", KAFKA_RAW_TOPIC, start_map, end_map, has_new)
    return has_new


# ---------------------------------------------------------------------------
# Qualite & indice journalier
# ---------------------------------------------------------------------------
def _statut_qualite(q: dict) -> tuple[str, str | None]:
    issues, status = [], "OK"
    if q["raw_count"] == 0:
        return "WARNING", "aucune donnee recue pour ce capteur"
    if q["validity_rate"] < SEUIL_VALIDITE_CRITIQUE:
        status = "CRITICAL"
        issues.append(f"validite {q['validity_rate']:.0%} < {SEUIL_VALIDITE_CRITIQUE:.0%}")
    if q["completeness_rate"] < SEUIL_COMPLETUDE_WARNING:
        status = "CRITICAL" if status == "CRITICAL" else "WARNING"
        issues.append(f"completude {q['completeness_rate']:.0%} < {SEUIL_COMPLETUDE_WARNING:.0%}")
    if q["clean_count"] > 0 and q["anomaly_rate"] > SEUIL_TAUX_ANOMALIE_WARNING:
        status = "CRITICAL" if status == "CRITICAL" else "WARNING"
        issues.append(f"taux d'anomalies {q['anomaly_rate']:.0%} > {SEUIL_TAUX_ANOMALIE_WARNING:.0%}")
    if q["invalid_count"] > 0:
        issues.append(f"{q['invalid_count']} valeur(s) hors bornes physiques")
    if q["duplicate_count"] > 0:
        issues.append(f"{q['duplicate_count']} doublon(s) supprime(s)")
    return status, "; ".join(issues) if issues else None


def _grade_qualite_air(avg_pm2_5: float | None, avg_pm10: float | None) -> str:
    p25 = avg_pm2_5 or 0.0
    p10 = avg_pm10 or 0.0
    if p25 > 55.0 or p10 > 100.0:
        return "Critique"
    if p25 > 35.0 or p10 > 50.0:
        return "Mauvais"
    if p25 > 15.0 or p10 > 30.0:
        return "Moyen"
    return "Bon"


# ---------------------------------------------------------------------------
# Couche 1 : BRONZE (Kafka raw_data -> bronze_air_quality_raw)
# ---------------------------------------------------------------------------
def run_bronze(batch_id: str | None = None) -> dict:
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    bid = _sanitize_batch_id(batch_id)
    engine = _engine()
    _ensure_tables(engine)
    saved = _load_saved_offsets(engine, KAFKA_RAW_TOPIC)
    start_map, end_map, has_new = _get_topic_ranges(KAFKA_RAW_TOPIC, saved)
    if not has_new or start_map is None:
        log.info("[BRONZE] Aucun nouveau message dans '%s' (lot=%s).", KAFKA_RAW_TOPIC, bid)
        engine.dispose()
        return {"batch_id": bid, "bronze_rows": 0}

    pg_user, pg_password, jdbc_url, _ = _pg_config()
    input_schema = StructType(
        [
            StructField("sensor_id", StringType()),
            StructField("timestamp", StringType()),
            StructField("location", StructType([StructField("lat", DoubleType()), StructField("lon", DoubleType())])),
            StructField(
                "measurements",
                StructType([StructField(c, DoubleType()) for c in POLLUTANTS + ["temperature", "humidity"]]),
            ),
            StructField("status", StringType()),
        ]
    )

    spark = _build_spark("EayyBronzeIngestion")
    try:
        bronze_df = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", KAFKA_RAW_TOPIC)
            .option("startingOffsets", json.dumps({KAFKA_RAW_TOPIC: start_map}))
            .option("endingOffsets", json.dumps({KAFKA_RAW_TOPIC: end_map}))
            .load()
            .withColumn("raw_payload", F.col("value").cast("string"))
            .withColumn("d", F.from_json(F.col("raw_payload"), input_schema))
            .select(
                F.lit(bid).alias("batch_id"),
                F.col("partition").cast("int").alias("kafka_partition"),
                F.col("offset").cast("long").alias("kafka_offset"),
                F.col("raw_payload"),
                F.col("d.sensor_id").alias("sensor_id"),
                F.col("d.timestamp").alias("raw_timestamp"),
                F.col("d.location.lat").alias("latitude"),
                F.col("d.location.lon").alias("longitude"),
                *[F.col(f"d.measurements.{c}").alias(c) for c in POLLUTANTS + ["temperature", "humidity"]],
                F.col("d.status").alias("status"),
                F.current_timestamp().alias("ingested_at"),
            )
            .cache()
        )
        bronze_count = bronze_df.count()
        if bronze_count > 0:
            (
                bronze_df.write.format("jdbc")
                .option("url", jdbc_url)
                .option("dbtable", "bronze_air_quality_raw")
                .option("user", pg_user)
                .option("password", pg_password)
                .option("driver", "org.postgresql.Driver")
                .mode("append")
                .save()
            )
    finally:
        spark.stop()

    try:
        _save_offsets(engine, KAFKA_RAW_TOPIC, end_map)
    finally:
        engine.dispose()

    log.info("[BRONZE] Lot %s : %d message(s) brut(s) stocke(s) dans bronze_air_quality_raw.", bid, bronze_count)
    return {"batch_id": bid, "bronze_rows": bronze_count}


# ---------------------------------------------------------------------------
# Couche 2 : SILVER (bronze_air_quality_raw -> air_quality_measurements + Kafka)
# ---------------------------------------------------------------------------
def run_silver(batch_id: str) -> dict:
    from pyspark.sql import functions as F
    from src.etl.collecte_maroc import SENSOR_IDS

    bid = _sanitize_batch_id(batch_id)
    engine = _engine()
    _ensure_tables(engine)
    with engine.connect() as conn:
        bronze_n = conn.execute(
            text("SELECT COUNT(*) FROM bronze_air_quality_raw WHERE batch_id = :b"), {"b": bid}
        ).scalar()
    if not bronze_n:
        log.info("[SILVER] Aucune donnee Bronze pour le lot %s.", bid)
        engine.dispose()
        return {"batch_id": bid, "clean_rows": 0, "anomalies": 0}

    pg_user, pg_password, jdbc_url, _ = _pg_config()
    spark = _build_spark("EayySilverCleaning")
    try:
        raw_df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", f"(SELECT * FROM bronze_air_quality_raw WHERE batch_id = '{bid}') AS b")
            .option("user", pg_user)
            .option("password", pg_password)
            .option("driver", "org.postgresql.Driver")
            .load()
            .select(
                F.col("sensor_id"),
                F.to_timestamp("raw_timestamp").alias("timestamp"),
                F.col("latitude"),
                F.col("longitude"),
                *[F.col(c) for c in POLLUTANTS + ["temperature", "humidity"]],
                F.coalesce(F.col("status"), F.lit("unknown")).alias("status"),
            )
        )

        def dans_bornes(c: str):
            lo, hi = BORNES_PHYSIQUES[c]
            return F.col(c).between(lo, hi)

        def meteo_ok(c: str):
            lo, hi = BORNES_PHYSIQUES[c]
            return F.col(c).isNull() | F.col(c).between(lo, hi)

        regle_valide = (
            dans_bornes("pm2_5")
            & dans_bornes("pm10")
            & dans_bornes("no2")
            & dans_bornes("o3")
            & (F.col("pm10") >= F.col("pm2_5"))
            & meteo_ok("temperature")
            & meteo_ok("humidity")
            & (F.col("timestamp") <= F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"))
        )

        flagged = (
            raw_df.withColumn("sid", F.coalesce(F.col("sensor_id"), F.lit("INCONNU")))
            .withColumn(
                "f_null",
                F.col("sensor_id").isNull()
                | F.col("timestamp").isNull()
                | F.greatest(*[F.col(c).isNull().cast("int") for c in POLLUTANTS]).cast("boolean"),
            )
            .withColumn("f_meteo_null", F.col("temperature").isNull() | F.col("humidity").isNull())
            .withColumn("f_invalid", ~F.col("f_null") & ~F.coalesce(regle_valide, F.lit(False)))
            .cache()
        )

        valid = flagged.filter(~F.col("f_null") & ~F.col("f_invalid"))
        dedup = valid.dropDuplicates(["sensor_id", "timestamp"])

        medianes = dedup.groupBy("sensor_id").agg(
            F.percentile_approx("temperature", 0.5).alias("med_temp"),
            F.percentile_approx("humidity", 0.5).alias("med_hum"),
        )
        clean = (
            dedup.join(medianes, "sensor_id", "left")
            .withColumn("temperature", F.coalesce("temperature", "med_temp"))
            .withColumn("humidity", F.coalesce("humidity", "med_hum"))
            .withColumn(
                "anomaly_rules",
                F.concat_ws(";", *[F.when(F.col(c) > s, F.lit(f"{c}>{s:g}")) for c, s in SEUILS_OMS.items()]),
            )
            .withColumn("is_anomaly", F.col("anomaly_rules") != "")
            .withColumn("anomaly_rules", F.when(F.col("is_anomaly"), F.col("anomaly_rules")))
            .withColumn("batch_id", F.lit(bid))
            .withColumn("processed_at", F.current_timestamp())
            .select(
                "batch_id",
                "sensor_id",
                "timestamp",
                "latitude",
                "longitude",
                *POLLUTANTS,
                "temperature",
                "humidity",
                "status",
                "is_anomaly",
                "anomaly_rules",
                "processed_at",
            )
            .cache()
        )

        q_raw = {
            r["sid"]: r
            for r in flagged.groupBy("sid")
            .agg(
                F.count("*").alias("raw_count"),
                F.sum(F.col("f_null").cast("int")).alias("null_count"),
                F.sum(F.col("f_meteo_null").cast("int")).alias("meteo_null_count"),
                F.sum(F.col("f_invalid").cast("int")).alias("invalid_count"),
            )
            .collect()
        }
        q_valid = {
            r["sensor_id"]: r["n"] for r in valid.groupBy("sensor_id").agg(F.count("*").alias("n")).collect()
        }
        q_clean = {
            r["sensor_id"]: r
            for r in clean.groupBy("sensor_id")
            .agg(F.count("*").alias("clean_count"), F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"))
            .collect()
        }

        clean_rows = sum(int(r["clean_count"]) for r in q_clean.values())
        anomaly_count = sum(int(r["anomaly_count"] or 0) for r in q_clean.values())

        # Idempotence en cas de relance Airflow sur le meme batch_id
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM air_quality_measurements WHERE batch_id = :b"), {"b": bid})
            conn.execute(text("DELETE FROM data_quality_metrics WHERE batch_id = :b"), {"b": bid})

        if clean_rows > 0:
            (
                clean.write.format("jdbc")
                .option("url", jdbc_url)
                .option("dbtable", "air_quality_measurements")
                .option("user", pg_user)
                .option("password", pg_password)
                .option("driver", "org.postgresql.Driver")
                .mode("append")
                .save()
            )

            def vers_kafka(df, topic: str) -> None:
                (
                    df.select(F.col("sensor_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
                    .write.format("kafka")
                    .option("kafka.bootstrap.servers", KAFKA_SERVER)
                    .option("topic", topic)
                    .save()
                )

            vers_kafka(clean, KAFKA_PROCESSED_TOPIC)
            if anomaly_count > 0:
                vers_kafka(clean.filter("is_anomaly"), KAFKA_ANOMALIES_TOPIC)
    finally:
        spark.stop()

    quality_rows = []
    for sid in sorted(set(SENSOR_IDS) | set(q_raw.keys())):
        r = q_raw.get(sid)
        c = q_clean.get(sid)
        raw = int(r["raw_count"]) if r else 0
        nulls = int(r["null_count"]) if r else 0
        clean_n = int(c["clean_count"]) if c else 0
        anom_n = int(c["anomaly_count"] or 0) if c else 0
        q = {
            "batch_id": bid,
            "sensor_id": sid,
            "raw_count": raw,
            "null_count": nulls,
            "meteo_null_count": int(r["meteo_null_count"]) if r else 0,
            "invalid_count": int(r["invalid_count"]) if r else 0,
            "duplicate_count": int(q_valid.get(sid, 0)) - clean_n,
            "clean_count": clean_n,
            "anomaly_count": anom_n,
            "completeness_rate": (1 - nulls / raw) if raw else None,
            "validity_rate": (clean_n / raw) if raw else None,
            "anomaly_rate": (anom_n / clean_n) if clean_n else None,
        }
        q["status"], q["issues"] = _statut_qualite(q)
        quality_rows.append(q)
        log.info("[SILVER] Qualite [%s] %s : %s", sid, q["status"], q["issues"] or "RAS")

    try:
        _insert_rows(engine, "data_quality_metrics", quality_rows)
    finally:
        engine.dispose()

    log.info("[SILVER] Lot %s : propres=%d anomalies=%d", bid, clean_rows, anomaly_count)
    return {"batch_id": bid, "clean_rows": clean_rows, "anomalies": anomaly_count}


# ---------------------------------------------------------------------------
# Couche 3 : GOLD — 3a) statistiques par lot (PySpark) et 3b) synthese jour (SQL)
# Executees en parallele dans le DAG Airflow (sans concurrence de memoire JVM).
# ---------------------------------------------------------------------------
def run_gold_batch(batch_id: str) -> dict:
    """Calcule les statistiques du lot courant via PySpark -> air_quality_batch_metrics."""
    from pyspark.sql import functions as F

    bid = _sanitize_batch_id(batch_id)
    engine = _engine()
    _ensure_tables(engine)
    with engine.connect() as conn:
        silver_n = conn.execute(
            text("SELECT COUNT(*) FROM air_quality_measurements WHERE batch_id = :b"), {"b": bid}
        ).scalar()
    if not silver_n:
        log.info("[GOLD-BATCH] Aucune ligne Silver pour le lot %s.", bid)
        engine.dispose()
        return {"batch_id": bid, "batch_metrics": 0}

    pg_user, pg_password, jdbc_url, _ = _pg_config()
    spark = _build_spark("EayyGoldBatchMetrics")
    try:
        batch_df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", f"(SELECT * FROM air_quality_measurements WHERE batch_id = '{bid}') AS s")
            .option("user", pg_user)
            .option("password", pg_password)
            .option("driver", "org.postgresql.Driver")
            .load()
        )
        aggs = [
            F.count("*").alias("record_count"),
            F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
            F.avg("temperature").alias("avg_temperature"),
            F.avg("humidity").alias("avg_humidity"),
        ]
        for c in POLLUTANTS:
            aggs += [
                F.avg(c).alias(f"avg_{c}"),
                F.percentile_approx(c, 0.5).alias(f"median_{c}"),
                F.min(c).alias(f"min_{c}"),
                F.max(c).alias(f"peak_{c}"),
                F.stddev(c).alias(f"std_{c}"),
            ]
        batch_stats = [r.asDict() for r in batch_df.groupBy("sensor_id").agg(*aggs).collect()]
    finally:
        spark.stop()

    metrics_rows = []
    for s in batch_stats:
        row = {"batch_id": bid}
        row.update({k: (float(v) if isinstance(v, float) else v) for k, v in s.items()})
        metrics_rows.append(row)

    try:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM air_quality_batch_metrics WHERE batch_id = :b"), {"b": bid})
        _insert_rows(engine, "air_quality_batch_metrics", metrics_rows)
    finally:
        engine.dispose()

    log.info("[GOLD-BATCH] Lot %s : %d metriques enregistrees.", bid, len(metrics_rows))
    return {"batch_id": bid, "batch_metrics": len(metrics_rows)}


def run_gold_daily(batch_id: str) -> dict:
    """Met a jour la synthese journaliere -> gold_air_quality_daily (en parallele de gold_batch)."""
    bid = _sanitize_batch_id(batch_id)
    engine = _engine()
    _ensure_tables(engine)
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT
                        DATE(timestamp) AS day,
                        sensor_id,
                        COUNT(*)::int AS total_readings,
                        COUNT(*) FILTER (WHERE is_anomaly)::int AS anomaly_count,
                        AVG(pm2_5) AS avg_pm2_5,
                        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY pm2_5) AS median_pm2_5,
                        MAX(pm2_5) AS max_pm2_5,
                        AVG(pm10) AS avg_pm10,
                        MAX(pm10) AS max_pm10,
                        AVG(no2) AS avg_no2,
                        AVG(o3) AS avg_o3,
                        AVG(temperature) AS avg_temperature,
                        AVG(humidity) AS avg_humidity
                    FROM air_quality_measurements
                    WHERE DATE(timestamp) IN (
                        SELECT DISTINCT DATE(timestamp) FROM air_quality_measurements WHERE batch_id = :b
                    )
                    GROUP BY DATE(timestamp), sensor_id
                    """
                ),
                {"b": bid},
            ).mappings().all()

        daily_rows = []
        for d in rows:
            total = int(d["total_readings"])
            anoms = int(d["anomaly_count"] or 0)
            avg_p25 = float(d["avg_pm2_5"]) if d["avg_pm2_5"] is not None else None
            avg_p10 = float(d["avg_pm10"]) if d["avg_pm10"] is not None else None
            daily_rows.append(
                {
                    "day": d["day"],
                    "sensor_id": d["sensor_id"],
                    "total_readings": total,
                    "anomaly_count": anoms,
                    "anomaly_rate": (anoms / total) if total else 0.0,
                    "avg_pm2_5": avg_p25,
                    "median_pm2_5": float(d["median_pm2_5"]) if d["median_pm2_5"] is not None else None,
                    "max_pm2_5": float(d["max_pm2_5"]) if d["max_pm2_5"] is not None else None,
                    "avg_pm10": avg_p10,
                    "max_pm10": float(d["max_pm10"]) if d["max_pm10"] is not None else None,
                    "avg_no2": float(d["avg_no2"]) if d["avg_no2"] is not None else None,
                    "avg_o3": float(d["avg_o3"]) if d["avg_o3"] is not None else None,
                    "avg_temperature": float(d["avg_temperature"]) if d["avg_temperature"] is not None else None,
                    "avg_humidity": float(d["avg_humidity"]) if d["avg_humidity"] is not None else None,
                    "air_quality_grade": _grade_qualite_air(avg_p25, avg_p10),
                }
            )

        if daily_rows:
            upsert_sql = text(
                """
                INSERT INTO gold_air_quality_daily (
                    day, sensor_id, total_readings, anomaly_count, anomaly_rate,
                    avg_pm2_5, median_pm2_5, max_pm2_5, avg_pm10, max_pm10,
                    avg_no2, avg_o3, avg_temperature, avg_humidity, air_quality_grade, updated_at
                ) VALUES (
                    :day, :sensor_id, :total_readings, :anomaly_count, :anomaly_rate,
                    :avg_pm2_5, :median_pm2_5, :max_pm2_5, :avg_pm10, :max_pm10,
                    :avg_no2, :avg_o3, :avg_temperature, :avg_humidity, :air_quality_grade,
                    (NOW() AT TIME ZONE 'UTC')
                )
                ON CONFLICT (day, sensor_id) DO UPDATE SET
                    total_readings = EXCLUDED.total_readings,
                    anomaly_count = EXCLUDED.anomaly_count,
                    anomaly_rate = EXCLUDED.anomaly_rate,
                    avg_pm2_5 = EXCLUDED.avg_pm2_5,
                    median_pm2_5 = EXCLUDED.median_pm2_5,
                    max_pm2_5 = EXCLUDED.max_pm2_5,
                    avg_pm10 = EXCLUDED.avg_pm10,
                    max_pm10 = EXCLUDED.max_pm10,
                    avg_no2 = EXCLUDED.avg_no2,
                    avg_o3 = EXCLUDED.avg_o3,
                    avg_temperature = EXCLUDED.avg_temperature,
                    avg_humidity = EXCLUDED.avg_humidity,
                    air_quality_grade = EXCLUDED.air_quality_grade,
                    updated_at = (NOW() AT TIME ZONE 'UTC')
                """
            )
            with engine.begin() as conn:
                conn.execute(upsert_sql, daily_rows)
    finally:
        engine.dispose()

    log.info("[GOLD-DAILY] Lot %s : %d ligne(s) journaliere(s) mise(s) a jour.", bid, len(daily_rows))
    return {"batch_id": bid, "daily_rows": len(daily_rows)}


def run_gold(batch_id: str) -> dict:
    """Execute les deux calculs Gold (lot + jour)."""
    b = run_gold_batch(batch_id)
    d = run_gold_daily(batch_id)
    return {**b, **d}


def run_spark_etl(batch_id: str | None = None) -> dict:
    """Enchaine Bronze -> Silver -> Gold en un seul appel."""
    bid = _sanitize_batch_id(batch_id)
    b = run_bronze(bid)
    if b["bronze_rows"] == 0:
        return {"batch_id": bid, "bronze_rows": 0, "clean_rows": 0, "anomalies": 0}
    s = run_silver(bid)
    g = run_gold(bid)
    return {**b, **s, **g}


# ---------------------------------------------------------------------------
# Controles (tables & qualite)
# ---------------------------------------------------------------------------
def verify_postgres_load() -> None:
    engine = _engine()
    try:
        _ensure_tables(engine)
        with engine.connect() as conn:
            br = conn.execute(text("SELECT COUNT(*), MAX(ingested_at) FROM bronze_air_quality_raw")).fetchone()
            si = conn.execute(
                text("SELECT COUNT(*), COUNT(*) FILTER (WHERE is_anomaly), MAX(processed_at) FROM air_quality_measurements")
            ).fetchone()
            gb = conn.execute(text("SELECT COUNT(*), MAX(batch_time) FROM air_quality_batch_metrics")).fetchone()
            gd = conn.execute(text("SELECT COUNT(*), MAX(updated_at) FROM gold_air_quality_daily")).fetchone()
        log.info("[BRONZE] bronze_air_quality_raw -> lignes=%s dernier=%s", *br)
        log.info("[SILVER] air_quality_measurements -> lignes=%s anomalies=%s dernier=%s", *si)
        log.info("[GOLD]   air_quality_batch_metrics -> lignes=%s dernier=%s", *gb)
        log.info("[GOLD]   gold_air_quality_daily -> lignes=%s dernier=%s", *gd)
    finally:
        engine.dispose()


def controle_qualite(batch_id: str | None = None) -> int:
    """Controle du lot (ou dernier lot). Declenche une alerte et retourne 1 si CRITIQUE."""
    engine = _engine()
    try:
        _ensure_tables(engine)
        with engine.connect() as conn:
            if batch_id:
                bid = _sanitize_batch_id(batch_id)
                rows = conn.execute(
                    text(
                        "SELECT sensor_id, status, issues, raw_count, clean_count "
                        "FROM data_quality_metrics WHERE batch_id = :b"
                    ),
                    {"b": bid},
                ).fetchall()
            else:
                rows = conn.execute(
                    text(
                        """
                        SELECT sensor_id, status, issues, raw_count, clean_count
                        FROM data_quality_metrics
                        WHERE batch_id = (SELECT batch_id FROM data_quality_metrics ORDER BY batch_time DESC LIMIT 1)
                        """
                    )
                ).fetchall()
            fraicheur = conn.execute(
                text(
                    "SELECT EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(timestamp))) / 60 "
                    "FROM air_quality_measurements"
                )
            ).scalar()
    finally:
        engine.dispose()

    if not rows:
        log.error("Aucun lot dans data_quality_metrics pour le lot %s.", batch_id or "courant")
        return 1

    problemes = []
    for r in rows:
        if r.status != "OK":
            log.warning("[%s] %s : %s", r.status, r.sensor_id, r.issues)
        if r.status == "CRITICAL":
            problemes.append(f"{r.sensor_id}: {r.issues}")

    raw_total = sum(r.raw_count for r in rows)
    clean_total = sum(r.clean_count for r in rows)
    validite = clean_total / raw_total if raw_total else 0.0
    log.info("Lot : %d brutes, %d propres, validite globale %.0f%%", raw_total, clean_total, validite * 100)
    if validite < SEUIL_VALIDITE_CRITIQUE:
        problemes.append(f"validite globale {validite:.0%} < {SEUIL_VALIDITE_CRITIQUE:.0%}")

    if fraicheur is None or float(fraicheur) > SEUIL_FRAICHEUR_MINUTES:
        problemes.append(f"donnees anciennes : derniere mesure il y a {fraicheur} min")

    if problemes:
        log.error("QUALITE CRITIQUE (lot=%s, raw=%d, clean=%d) : %s", batch_id or "latest", raw_total, clean_total, " | ".join(problemes))
        return 1

    log.info("Qualite des donnees OK.")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="ETL Spark Medallion (Bronze -> Silver -> Gold)")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--stage", choices=["bronze", "silver", "gold", "gold_batch", "gold_daily", "all"], default=None)
    group.add_argument("--verify-only", action="store_true", help="Controle les tables Bronze/Silver/Gold.")
    group.add_argument("--quality-check", action="store_true", help="Controle qualite du lot.")
    parser.add_argument("--batch-id", default=None, help="Identifiant de lot partage entre Bronze/Silver/Gold.")
    args = parser.parse_args()

    if args.verify_only:
        verify_postgres_load()
    elif args.quality_check:
        sys.exit(controle_qualite(args.batch_id))
    elif args.stage == "bronze":
        run_bronze(args.batch_id)
    elif args.stage == "silver":
        run_silver(args.batch_id)
    elif args.stage == "gold":
        run_gold(args.batch_id)
    elif args.stage == "gold_batch":
        run_gold_batch(args.batch_id)
    elif args.stage == "gold_daily":
        run_gold_daily(args.batch_id)
    else:
        run_spark_etl(args.batch_id)


if __name__ == "__main__":
    main()
