"""
Backfill historique automatique et idempotent en architecture Medallion (Phase 2, Tache 3).

Etapes explicites (alignees sur `eayy_etl_spark_pg`) :
  - `--stage check`  : detecte heure par heure les trous dans Silver (`air_quality_measurements`).
  - `--stage bronze` : recupere les heures manquantes via Open-Meteo (zone `nord` / `sud`)
                       et archive le brut dans `bronze_air_quality_raw` (`batch_id`).
  - `--stage silver` : lit `bronze_air_quality_raw` pour `batch_id`, nettoie/valide
                       (nulls, bornes physiques, `pm10 >= pm2_5`), dedoublonne par heure
                       et applique les regles OMS -> `air_quality_measurements`.
  - `--stage gold`   : recalcule `gold_air_quality_daily` (+ indice Bon/Moyen/Mauvais/Critique).

Execute par le DAG Airflow `eayy_backfill_historique`.
"""
from __future__ import annotations

import argparse
import json
import logging
import os

from src.etl.backfill_window import resolve_window
from datetime import datetime, timedelta, timezone

import requests
from sqlalchemy import text

from src.etl.collecte_maroc import SENSOR_IDS, stations_par_zone
from src.etl.traitement_spark import (
    BORNES_PHYSIQUES,
    SEUILS_OMS,
    _engine,
    _ensure_tables,
    _grade_qualite_air,
    _sanitize_batch_id,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)


def _existing_hour_buckets(conn, cutoff: datetime) -> dict[str, set[datetime]]:
    """Retourne les heures UTC deja presentes par capteur dans Silver."""
    rows = conn.execute(
        text(
            """
            SELECT DISTINCT sensor_id, DATE_TRUNC('hour', timestamp) AS hour_bucket
            FROM air_quality_measurements
            WHERE timestamp >= :cutoff
            """
        ),
        {"cutoff": cutoff - timedelta(hours=1)},
    ).fetchall()
    by_sensor: dict[str, set[datetime]] = {sid: set() for sid in SENSOR_IDS}
    for sid, h in rows:
        dt = h.replace(tzinfo=None) if hasattr(h, "replace") else h
        by_sensor.setdefault(sid, set()).add(dt)
    return by_sensor


def detecter_trous_historiques(days: int = 7, *, window=None) -> dict:
    """Detecte les heures manquantes sur les `days` derniers jours pour chaque site."""
    start_hour, end_hour = window or resolve_window(days)
    days = (end_hour - start_hour).days + 1
    expected_hours: set[datetime] = set()
    cur = start_hour
    while cur <= end_hour:
        expected_hours.add(cur)
        cur += timedelta(hours=1)

    engine = _engine()
    _ensure_tables(engine)
    try:
        with engine.connect() as conn:
            present = _existing_hour_buckets(conn, start_hour)
    finally:
        engine.dispose()

    missing_by_site: dict[str, int] = {}
    for sid in SENSOR_IDS:
        missing = len(expected_hours - present.get(sid, set()))
        if missing > 0:
            missing_by_site[sid] = missing

    total_missing = sum(missing_by_site.values())
    result = {
        "days": days,
        "expected_hours_per_site": len(expected_hours),
        "has_gaps": total_missing > 0,
        "total_missing_hours": total_missing,
        "sites_with_gaps": missing_by_site,
    }
    log.info(
        "[BACKFILL-CHECK] Fenetre=%dj (%d h/site) -> trous=%s (%d h manquantes sur %d sites)",
        days,
        len(expected_hours),
        result["has_gaps"],
        total_missing,
        len(missing_by_site),
    )
    return result


# ---------------------------------------------------------------------------
# Couche 1 : BRONZE (Open-Meteo -> bronze_air_quality_raw)
# ---------------------------------------------------------------------------
def run_bronze_backfill(zone: str, days: int, batch_id: str | None = None, *, window=None) -> dict:
    """Telecharge les heures manquantes depuis Open-Meteo et les stocke brutes dans Bronze."""
    bid = _sanitize_batch_id(batch_id or f"bf_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}")
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    start_hour, end_hour = window or resolve_window(days)
    days = (end_hour - start_hour).days + 1
    stations = stations_par_zone(zone)

    engine = _engine()
    _ensure_tables(engine)
    with engine.connect() as conn:
        existing_hours = _existing_hour_buckets(conn, start_hour)

    bronze_rows: list[dict] = []
    skipped_existing = 0

    for st in stations:
        sid, lat, lon = st["sensor_id"], st["lat"], st["lon"]
        air_res = requests.get(
            "https://air-quality-api.open-meteo.com/v1/air-quality",
            params={
                "latitude": lat,
                "longitude": lon,
                "hourly": "pm10,pm2_5,nitrogen_dioxide,ozone",
                "start_date": start_hour.date().isoformat(),
                "end_date": end_hour.date().isoformat(),
                "timezone": "UTC",
            },
            timeout=20,
        )
        air_res.raise_for_status()
        weather_res = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude": lat,
                "longitude": lon,
                "hourly": "temperature_2m,relative_humidity_2m",
                "start_date": start_hour.date().isoformat(),
                "end_date": end_hour.date().isoformat(),
                "timezone": "UTC",
            },
            timeout=20,
        )
        weather_res.raise_for_status()

        ah = air_res.json().get("hourly", {})
        wh = weather_res.json().get("hourly", {})
        w_by_t = {
            t: (wh["temperature_2m"][i], wh["relative_humidity_2m"][i])
            for i, t in enumerate(wh.get("time", []))
        }

        sensor_hours = existing_hours.setdefault(sid, set())
        added_st = 0
        for i, t_str in enumerate(ah.get("time", [])):
            ts = datetime.strptime(t_str, "%Y-%m-%dT%H:%M")
            if not (start_hour <= ts <= end_hour):
                continue
            if ts in sensor_hours:
                skipped_existing += 1
                continue

            temp, hum = w_by_t.get(t_str, (None, None))
            raw_vals = {
                "pm2_5": ah["pm2_5"][i],
                "pm10": ah["pm10"][i],
                "no2": ah["nitrogen_dioxide"][i],
                "o3": ah["ozone"][i],
                "temperature": temp,
                "humidity": hum,
            }
            payload = {
                "sensor_id": sid,
                "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "location": {"lat": lat, "lon": lon},
                "measurements": raw_vals,
                "status": "backfill",
            }
            bronze_rows.append(
                {
                    "batch_id": bid,
                    "kafka_partition": None,
                    "kafka_offset": None,
                    "raw_payload": json.dumps(payload),
                    "sensor_id": sid,
                    "raw_timestamp": payload["timestamp"],
                    "latitude": lat,
                    "longitude": lon,
                    "pm2_5": float(raw_vals["pm2_5"]) if raw_vals["pm2_5"] is not None else None,
                    "pm10": float(raw_vals["pm10"]) if raw_vals["pm10"] is not None else None,
                    "no2": float(raw_vals["no2"]) if raw_vals["no2"] is not None else None,
                    "o3": float(raw_vals["o3"]) if raw_vals["o3"] is not None else None,
                    "temperature": float(raw_vals["temperature"]) if raw_vals["temperature"] is not None else None,
                    "humidity": float(raw_vals["humidity"]) if raw_vals["humidity"] is not None else None,
                    "status": "backfill",
                    "ingested_at": now_utc,
                }
            )
            added_st += 1

        log.info("[BACKFILL-BRONZE-%s] %s : +%d ligne(s) brute(s)", zone, sid, added_st)

    try:
        if bronze_rows:
            zone_sids = [s["sensor_id"] for s in stations]
            with engine.begin() as conn:
                # Idempotence en cas de retry Airflow sur le meme batch_id et la meme zone
                conn.execute(
                    text(
                        "DELETE FROM bronze_air_quality_raw "
                        "WHERE batch_id = :b AND sensor_id = ANY(:sids)"
                    ),
                    {"b": bid, "sids": zone_sids},
                )
                conn.execute(
                    text(
                        """
                        INSERT INTO bronze_air_quality_raw (
                            batch_id, kafka_partition, kafka_offset, raw_payload,
                            sensor_id, raw_timestamp, latitude, longitude,
                            pm2_5, pm10, no2, o3, temperature, humidity, status, ingested_at
                        ) VALUES (
                            :batch_id, :kafka_partition, :kafka_offset, :raw_payload,
                            :sensor_id, :raw_timestamp, :latitude, :longitude,
                            :pm2_5, :pm10, :no2, :o3, :temperature, :humidity, :status, :ingested_at
                        )
                        """
                    ),
                    bronze_rows,
                )
    finally:
        engine.dispose()

    log.info(
        "[BACKFILL-BRONZE-%s] Lot %s : bronze=%d, deja_presentes=%d",
        zone,
        bid,
        len(bronze_rows),
        skipped_existing,
    )
    return {"batch_id": bid, "bronze_inserted": len(bronze_rows), "skipped_existing": skipped_existing}


# ---------------------------------------------------------------------------
# Couche 2 : SILVER (bronze_air_quality_raw -> air_quality_measurements)
# ---------------------------------------------------------------------------
def run_silver_backfill(batch_id: str, days: int = 7, *, window=None) -> dict:
    """Nettoie le lot Bronze `batch_id`, applique les regles OMS et ecrit dans Silver."""
    bid = _sanitize_batch_id(batch_id)
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff, last_hour = window or resolve_window(days)

    engine = _engine()
    _ensure_tables(engine)
    try:
        # Keep previous successful inserts on retries, including partial Bronze reruns.
        with engine.connect() as conn:
            bronze_rows = conn.execute(
                text(
                    """
                    SELECT sensor_id, raw_timestamp, latitude, longitude,
                           pm2_5, pm10, no2, o3, temperature, humidity, status
                    FROM bronze_air_quality_raw
                    WHERE batch_id = :b
                    ORDER BY sensor_id, raw_timestamp
                    """
                ),
                {"b": bid},
            ).mappings().all()
            existing_hours = _existing_hour_buckets(conn, cutoff)

        if not bronze_rows:
            log.info("[BACKFILL-SILVER] Aucune ligne Bronze pour le lot %s.", bid)
            return {"batch_id": bid, "silver_inserted": 0, "anomalies": 0, "rejected": 0}

        silver_rows: list[dict] = []
        rejected = 0
        duplicates = 0
        anomalies = 0

        for r in bronze_rows:
            sid = r["sensor_id"]
            raw_ts = r["raw_timestamp"]
            if not sid or not raw_ts:
                rejected += 1
                continue
            try:
                ts = datetime.strptime(raw_ts.replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
            except ValueError:
                rejected += 1
                continue

            hour_bucket = ts.replace(minute=0, second=0, microsecond=0)
            if not cutoff <= hour_bucket <= last_hour:
                rejected += 1
                continue
            sensor_hours = existing_hours.setdefault(sid, set())
            if hour_bucket in sensor_hours:
                duplicates += 1
                continue

            raw_vals = {
                "pm2_5": r["pm2_5"],
                "pm10": r["pm10"],
                "no2": r["no2"],
                "o3": r["o3"],
                "temperature": r["temperature"],
                "humidity": r["humidity"],
            }
            if any(v is None for v in raw_vals.values()):
                rejected += 1
                continue

            vals = {k: float(v) for k, v in raw_vals.items()}
            if not all(BORNES_PHYSIQUES[k][0] <= vals[k] <= BORNES_PHYSIQUES[k][1] for k in BORNES_PHYSIQUES):
                rejected += 1
                continue
            if vals["pm10"] < vals["pm2_5"]:
                rejected += 1
                continue

            triggered = [f"{c}>{s:g}" for c, s in SEUILS_OMS.items() if vals[c] > s]
            is_anom = bool(triggered)
            if is_anom:
                anomalies += 1

            silver_rows.append(
                {
                    "batch_id": bid,
                    "sensor_id": sid,
                    "timestamp": ts,
                    "latitude": r["latitude"],
                    "longitude": r["longitude"],
                    **vals,
                    "status": r["status"] or "backfill",
                    "is_anomaly": is_anom,
                    "anomaly_rules": ";".join(triggered) if triggered else None,
                    "processed_at": now_utc,
                }
            )
            sensor_hours.add(hour_bucket)

        if silver_rows:
            with engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        INSERT INTO air_quality_measurements (
                            batch_id, sensor_id, timestamp, latitude, longitude,
                            pm2_5, pm10, no2, o3, temperature, humidity,
                            status, is_anomaly, anomaly_rules, processed_at
                        ) VALUES (
                            :batch_id, :sensor_id, :timestamp, :latitude, :longitude,
                            :pm2_5, :pm10, :no2, :o3, :temperature, :humidity,
                            :status, :is_anomaly, :anomaly_rules, :processed_at
                        )
                        """
                    ),
                    silver_rows,
                )
    finally:
        engine.dispose()

    log.info(
        "[BACKFILL-SILVER] Lot %s : silver=%d, anomalies=%d, doublons=%d, rejetees=%d",
        bid,
        len(silver_rows),
        anomalies,
        duplicates,
        rejected,
    )
    return {
        "batch_id": bid,
        "silver_inserted": len(silver_rows),
        "anomalies": anomalies,
        "duplicates": duplicates,
        "rejected": rejected,
    }


# ---------------------------------------------------------------------------
# Couche 3 : GOLD (air_quality_measurements -> gold_air_quality_daily)
# ---------------------------------------------------------------------------
def recompute_gold_daily(days: int, *, window=None) -> int:
    """Recalcule `gold_air_quality_daily` pour les `days` derniers jours (idempotent)."""
    first, last = window or resolve_window(days)
    days = (last - first).days + 1
    cutoff = first.replace(hour=0)
    until = last.replace(hour=0) + timedelta(days=1)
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
                    WHERE timestamp >= :cutoff AND timestamp < :until
                    GROUP BY DATE(timestamp), sensor_id
                    """
                ),
                {"cutoff": cutoff, "until": until},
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
            with engine.begin() as conn:
                conn.execute(
                    text(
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
                    ),
                    daily_rows,
                )
    finally:
        engine.dispose()

    log.info("[BACKFILL-GOLD] %d ligne(s) recalculee(s) dans gold_air_quality_daily (%d j).", len(daily_rows), days)
    return len(daily_rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill historique Medallion (Bronze -> Silver -> Gold)")
    parser.add_argument("--stage", choices=["check", "bronze", "silver", "gold", "all"], default="all")
    parser.add_argument("--zone", choices=["nord", "sud", "all"], default="all")
    parser.add_argument("--days", type=int, default=7, help="Fenetre de jours passes (1-90).")
    parser.add_argument("--batch-id", default=None)
    parser.add_argument("--start-date", default=os.getenv("BF_START_DATE"))
    parser.add_argument("--end-date", default=os.getenv("BF_END_DATE"))
    args = parser.parse_args()
    window = resolve_window(args.days, args.start_date, args.end_date)

    if args.stage == "check":
        print(json.dumps(detecter_trous_historiques(args.days, window=window)))
    elif args.stage == "bronze":
        run_bronze_backfill(args.zone, args.days, args.batch_id, window=window)
    elif args.stage == "silver":
        run_silver_backfill(args.batch_id, args.days, window=window)
    elif args.stage == "gold":
        recompute_gold_daily(args.days, window=window)
    else:
        b = run_bronze_backfill(args.zone, args.days, args.batch_id, window=window)
        run_silver_backfill(b["batch_id"], args.days, window=window)
        recompute_gold_daily(args.days, window=window)


if __name__ == "__main__":
    main()
