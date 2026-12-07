"""
Traitement ETL PySpark pour la qualite de l'air (equipe EAYY).

Kafka `raw_data`
   -> 1. Inspection   : nulls, valeurs physiquement impossibles, doublons (par capteur)
   -> 2. Nettoyage    : suppression des lignes invalides, imputation meteo par la mediane
   -> 3. Regles OMS   : is_anomaly + anomaly_rules (AUCUNE prediction ML ici)
   -> 4. Statistiques : moyenne, mediane, min, max, ecart-type par capteur
Sorties :
   - PostgreSQL `air_quality_measurements`  (toutes les lignes propres, normales + anomalies)
   - PostgreSQL `air_quality_batch_metrics` (statistiques par capteur et par lot)
   - PostgreSQL `data_quality_metrics`      (qualite des donnees par capteur et par lot)
   - Kafka `processed_data` (toutes les lignes propres) et `anomalies` (anomalies seules)

Modes :
   python traitement_spark.py                  -> lance l'ETL
   python traitement_spark.py --verify-only    -> controle des tables PostgreSQL
   python traitement_spark.py --quality-check  -> controle qualite du dernier lot (exit 1 si CRITIQUE)
"""

import argparse
import json
import logging
import os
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
# Regles metier
# ---------------------------------------------------------------------------
POLLUTANTS = ["pm2_5", "pm10", "no2", "o3"]

# Seuils d'anomalie (OMS / UE), en ug/m3 -- identiques au repli de l'API FastAPI
SEUILS_OMS = {"pm2_5": 35.0, "pm10": 50.0, "no2": 90.0, "o3": 120.0}

# Bornes physiques : au-dela, la mesure est consideree comme une erreur capteur
BORNES_PHYSIQUES = {
    "pm2_5": (0.0, 1000.0),
    "pm10": (0.0, 2000.0),
    "no2": (0.0, 1000.0),
    "o3": (0.0, 600.0),
    "temperature": (-20.0, 60.0),
    "humidity": (0.0, 100.0),
}

# Seuils de qualite des donnees
SEUIL_COMPLETUDE_WARNING = 0.90   # < 90 % de lignes completes -> WARNING
SEUIL_VALIDITE_CRITIQUE = 0.80    # < 80 % de lignes retenues  -> CRITICAL
SEUIL_TAUX_ANOMALIE_WARNING = 0.50  # > 50 % d'anomalies (capteur suspect) -> WARNING
SEUIL_FRAICHEUR_MINUTES = 30      # pas de donnee depuis 30 min -> CRITICAL


# ---------------------------------------------------------------------------
# PostgreSQL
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
    "ALTER TABLE air_quality_measurements ADD COLUMN IF NOT EXISTS anomaly_rules VARCHAR(100)",
    """
    CREATE TABLE IF NOT EXISTS air_quality_batch_metrics (
        id SERIAL PRIMARY KEY,
        sensor_id VARCHAR(50) NOT NULL,
        batch_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        record_count INT NOT NULL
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
]

# Colonnes statistiques de air_quality_batch_metrics (ajoutees si la table existe deja)
STAT_COLUMNS = ["batch_id VARCHAR(40)", "anomaly_count INT DEFAULT 0",
                "avg_temperature DOUBLE PRECISION", "avg_humidity DOUBLE PRECISION"]
for _p in POLLUTANTS:
    for _s in ["avg", "median", "min", "peak", "std"]:
        STAT_COLUMNS.append(f"{_s}_{_p} DOUBLE PRECISION")


def _ensure_tables(engine) -> None:
    with engine.begin() as conn:
        for ddl in DDL_TABLES:
            conn.execute(text(ddl))
        for col_def in STAT_COLUMNS:
            conn.execute(text(f"ALTER TABLE air_quality_batch_metrics ADD COLUMN IF NOT EXISTS {col_def}"))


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
# Qualite : statut d'un capteur pour un lot
# ---------------------------------------------------------------------------
def _statut_qualite(q: dict) -> tuple[str, str]:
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


# ---------------------------------------------------------------------------
# ETL Spark
# ---------------------------------------------------------------------------
def run_spark_etl() -> dict:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    from src.etl.collecte_maroc import SENSOR_IDS

    engine = _engine()
    _ensure_tables(engine)
    saved = _load_saved_offsets(engine, KAFKA_RAW_TOPIC)
    start_map, end_map, has_new = _get_topic_ranges(KAFKA_RAW_TOPIC, saved)
    if not has_new or start_map is None:
        log.info("Aucun nouveau message dans '%s'.", KAFKA_RAW_TOPIC)
        engine.dispose()
        return {"processed_rows": 0, "anomalies": 0}

    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    pg_user, pg_password, jdbc_url, _ = _pg_config()

    input_schema = StructType([
        StructField("sensor_id", StringType()),
        StructField("timestamp", StringType()),
        StructField("location", StructType([StructField("lat", DoubleType()), StructField("lon", DoubleType())])),
        StructField("measurements", StructType(
            [StructField(c, DoubleType()) for c in POLLUTANTS + ["temperature", "humidity"]]
        )),
        StructField("status", StringType()),
    ])

    spark = (
        SparkSession.builder.appName("EayyAirQualitySparkETL")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.ivy", "/tmp/.ivy2")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # ---- Lecture Kafka ------------------------------------------------
        parsed = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", KAFKA_RAW_TOPIC)
            .option("startingOffsets", json.dumps({KAFKA_RAW_TOPIC: start_map}))
            .option("endingOffsets", json.dumps({KAFKA_RAW_TOPIC: end_map}))
            .load()
            .select(F.from_json(F.col("value").cast("string"), input_schema).alias("d"))
            .select(
                F.col("d.sensor_id").alias("sensor_id"),
                F.to_timestamp("d.timestamp").alias("timestamp"),
                F.col("d.location.lat").alias("latitude"),
                F.col("d.location.lon").alias("longitude"),
                *[F.col(f"d.measurements.{c}").alias(c) for c in POLLUTANTS + ["temperature", "humidity"]],
                F.coalesce(F.col("d.status"), F.lit("unknown")).alias("status"),
            )
        )

        # ---- 1. Inspection : marquage de chaque ligne ----------------------
        def dans_bornes(c: str):
            lo, hi = BORNES_PHYSIQUES[c]
            return F.col(c).between(lo, hi)

        def meteo_ok(c: str):
            lo, hi = BORNES_PHYSIQUES[c]
            return F.col(c).isNull() | F.col(c).between(lo, hi)

        regle_valide = (
            dans_bornes("pm2_5") & dans_bornes("pm10") & dans_bornes("no2") & dans_bornes("o3")
            & (F.col("pm10") >= F.col("pm2_5"))
            & meteo_ok("temperature") & meteo_ok("humidity")
            & (F.col("timestamp") <= F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"))
        )

        flagged = (
            parsed
            .withColumn("sid", F.coalesce(F.col("sensor_id"), F.lit("INCONNU")))
            .withColumn("f_null", F.col("sensor_id").isNull() | F.col("timestamp").isNull()
                        | F.greatest(*[F.col(c).isNull().cast("int") for c in POLLUTANTS]).cast("boolean"))
            .withColumn("f_meteo_null", F.col("temperature").isNull() | F.col("humidity").isNull())
            .withColumn("f_invalid", ~F.col("f_null") & ~F.coalesce(regle_valide, F.lit(False)))
            .cache()
        )

        # ---- 2. Nettoyage ---------------------------------------------------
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
        )

        # ---- 3. Regles OMS (pas de ML) --------------------------------------
        clean = (
            clean
            .withColumn("is_anomaly", F.lit(False))
            .withColumn("anomaly_rules", F.concat_ws(
                ";", *[F.when(F.col(c) > s, F.lit(f"{c}>{s:g}")) for c, s in SEUILS_OMS.items()]
            ))
            .withColumn("is_anomaly", F.col("anomaly_rules") != "")
            .withColumn("anomaly_rules", F.when(F.col("is_anomaly"), F.col("anomaly_rules")))
            .withColumn("processed_at", F.current_timestamp())
            .select("sensor_id", "timestamp", "latitude", "longitude", *POLLUTANTS,
                    "temperature", "humidity", "status", "is_anomaly", "anomaly_rules", "processed_at")
            .cache()
        )

        # ---- Mesures de qualite par capteur --------------------------------
        q_raw = {r["sid"]: r for r in flagged.groupBy("sid").agg(
            F.count("*").alias("raw_count"),
            F.sum(F.col("f_null").cast("int")).alias("null_count"),
            F.sum(F.col("f_meteo_null").cast("int")).alias("meteo_null_count"),
            F.sum(F.col("f_invalid").cast("int")).alias("invalid_count"),
        ).collect()}
        q_valid = {r["sensor_id"]: r["n"] for r in valid.groupBy("sensor_id").agg(F.count("*").alias("n")).collect()}

        # ---- 4. Statistiques par capteur ------------------------------------
        aggs = [F.count("*").alias("record_count"),
                F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
                F.avg("temperature").alias("avg_temperature"),
                F.avg("humidity").alias("avg_humidity")]
        for c in POLLUTANTS:
            aggs += [F.avg(c).alias(f"avg_{c}"), F.percentile_approx(c, 0.5).alias(f"median_{c}"),
                     F.min(c).alias(f"min_{c}"), F.max(c).alias(f"peak_{c}"), F.stddev(c).alias(f"std_{c}")]
        stats = {r["sensor_id"]: r.asDict() for r in clean.groupBy("sensor_id").agg(*aggs).collect()}

        processed_rows = sum(s["record_count"] for s in stats.values())
        anomaly_count = sum(s["anomaly_count"] for s in stats.values())

        # ---- Ecritures ------------------------------------------------------
        if processed_rows > 0:
            (clean.write.format("jdbc").option("url", jdbc_url)
             .option("dbtable", "air_quality_measurements").option("user", pg_user)
             .option("password", pg_password).option("driver", "org.postgresql.Driver")
             .mode("append").save())

            def vers_kafka(df, topic: str) -> None:
                (df.select(F.col("sensor_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
                 .write.format("kafka").option("kafka.bootstrap.servers", KAFKA_SERVER)
                 .option("topic", topic).save())

            vers_kafka(clean, KAFKA_PROCESSED_TOPIC)
            if anomaly_count > 0:
                vers_kafka(clean.filter("is_anomaly"), KAFKA_ANOMALIES_TOPIC)
    finally:
        spark.stop()

    # ---- Tables de statistiques et de qualite (petits volumes) -------------
    metrics_rows = []
    for sid, s in stats.items():
        row = {"batch_id": batch_id}
        row.update({k: (float(v) if isinstance(v, float) else v) for k, v in s.items()})
        metrics_rows.append(row)
        log.info("Statistiques [%s] : %s", sid, row)

    quality_rows = []
    for sid in sorted(set(SENSOR_IDS) | set(q_raw.keys())):
        r = q_raw.get(sid)
        raw = int(r["raw_count"]) if r else 0
        nulls = int(r["null_count"]) if r else 0
        clean_n = int(stats.get(sid, {}).get("record_count", 0))
        anom_n = int(stats.get(sid, {}).get("anomaly_count", 0) or 0)
        q = {
            "batch_id": batch_id,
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
        log.info("Qualite [%s] %s : %s", sid, q["status"], q["issues"] or "RAS")

    try:
        _insert_rows(engine, "air_quality_batch_metrics", metrics_rows)
        _insert_rows(engine, "data_quality_metrics", quality_rows)
        _save_offsets(engine, KAFKA_RAW_TOPIC, end_map)
    finally:
        engine.dispose()

    log.info("ETL termine : lot=%s lignes=%d anomalies=%d", batch_id, processed_rows, anomaly_count)
    return {"processed_rows": processed_rows, "anomalies": anomaly_count}


# ---------------------------------------------------------------------------
# Controles
# ---------------------------------------------------------------------------
def verify_postgres_load() -> None:
    engine = _engine()
    try:
        _ensure_tables(engine)
        with engine.connect() as conn:
            m = conn.execute(text(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE is_anomaly), MAX(processed_at) FROM air_quality_measurements"
            )).fetchone()
            b = conn.execute(text("SELECT COUNT(*), MAX(batch_time) FROM air_quality_batch_metrics")).fetchone()
        log.info("air_quality_measurements -> lignes=%s anomalies=%s dernier=%s", *m)
        log.info("air_quality_batch_metrics -> lignes=%s dernier=%s", *b)
    finally:
        engine.dispose()


def controle_qualite() -> int:
    """Controle du dernier lot. Retourne 1 (echec Airflow -> alerte) si la qualite est CRITIQUE."""
    engine = _engine()
    try:
        _ensure_tables(engine)
        with engine.connect() as conn:
            rows = conn.execute(text(
                """
                SELECT sensor_id, status, issues, raw_count, clean_count
                FROM data_quality_metrics
                WHERE batch_id = (SELECT batch_id FROM data_quality_metrics ORDER BY batch_time DESC LIMIT 1)
                """
            )).fetchall()
            fraicheur = conn.execute(text(
                "SELECT EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(timestamp))) / 60 "
                "FROM air_quality_measurements"
            )).scalar()
    finally:
        engine.dispose()

    if not rows:
        log.error("Aucun lot dans data_quality_metrics.")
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
        log.error("QUALITE CRITIQUE : %s", " | ".join(problemes))
        return 1
    log.info("Qualite des donnees OK.")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Traitement Spark ETL qualite de l'air")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--verify-only", action="store_true", help="Controle les tables PostgreSQL.")
    group.add_argument("--quality-check", action="store_true", help="Controle qualite du dernier lot.")
    args = parser.parse_args()

    if args.verify_only:
        verify_postgres_load()
    elif args.quality_check:
        sys.exit(controle_qualite())
    else:
        run_spark_etl()


if __name__ == "__main__":
    main()
