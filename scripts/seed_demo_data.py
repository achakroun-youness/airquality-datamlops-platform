"""
Données de démonstration pour PostgreSQL (tests, démo de soutenance).

Le pipeline réel (Open-Meteo -> Kafka -> Spark -> PostgreSQL) n'accumule que
quelques lignes par heure : le DAG d'entraînement quotidien refuse de tourner
tant qu'il n'a pas au moins 100 lignes et des exemples des deux classes.
Ce script insère, pour les 10 sites de `src/etl/collecte_maroc.py`, des mesures
toutes les 10 minutes sur les N derniers jours, construites à partir du jeu
historique `data/historical/openaq_history.csv`, avec les mêmes règles OMS que
l'ETL Spark. Il remplit aussi `air_quality_batch_metrics` et
`data_quality_metrics` comme le ferait l'ETL.

Toutes les lignes sont marquées (status = 'demo', batch_id 'demo-...') :
`--purge` les supprime sans toucher aux vraies données.

Usage (depuis la racine du dépôt, PostgreSQL du docker-compose démarré) :
    pip install pandas sqlalchemy psycopg2-binary
    python scripts/seed_demo_data.py --days 5
    python scripts/seed_demo_data.py --purge
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
HISTORY_CSV = ROOT / "data" / "historical" / "openaq_history.csv"

# Mêmes sites que src/etl/collecte_maroc.py, avec un profil de pollution
# (facteur particules, facteur NO2) pour obtenir des sites contrastés.
SITES = [
    ("AGADIR_CENTRE", 30.4278, -9.5981, 0.85, 0.8),
    ("CASABLANCA_CENTRE", 33.5731, -7.5898, 1.05, 1.6),
    ("CASABLANCA_AIN_SEBAA", 33.6061, -7.5300, 1.15, 2.1),
    ("RABAT_CENTRE", 34.0209, -6.8416, 0.95, 1.3),
    ("MARRAKECH_CENTRE", 31.6295, -7.9811, 1.05, 1.2),
    ("TANGER_PORT", 35.7595, -5.8340, 0.9, 1.5),
    ("FES_CENTRE", 34.0181, -5.0078, 1.0, 1.1),
    ("SAFI_INDUSTRIEL", 32.2994, -9.2372, 1.15, 1.9),
    ("OUARZAZATE", 30.9335, -6.9370, 1.2, 0.5),
    ("LAAYOUNE", 27.1253, -13.1625, 1.25, 0.4),
]
# Identiques à SEUILS_OMS dans src/etl/traitement_spark.py
SEUILS_OMS = {"pm2_5": 35.0, "pm10": 50.0, "no2": 90.0, "o3": 120.0}
POLLUTANTS = ["pm2_5", "pm10", "no2", "o3"]
STEP_MINUTES = 10


def _engine():
    url = "postgresql+psycopg2://{u}:{p}@{h}:{port}/{db}".format(
        u=os.getenv("POSTGRES_USER", "eayy"),
        p=os.getenv("POSTGRES_PASSWORD", "e-ayy_pwd_maie2026"),
        h=os.getenv("POSTGRES_HOST_LOCAL", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.getenv("POSTGRES_DB", "airquality_db"),
    )
    return create_engine(url)


def _regles(row: pd.Series) -> str | None:
    hits = [f"{c}>{s:g}" for c, s in SEUILS_OMS.items() if row[c] > s]
    return ";".join(hits) if hits else None


def generer(days: int, seed: int = 7) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    hist = pd.read_csv(HISTORY_CSV)
    now = datetime.now(timezone.utc).replace(tzinfo=None, second=0, microsecond=0)
    now -= timedelta(minutes=now.minute % STEP_MINUTES)
    steps = days * 24 * 60 // STEP_MINUTES
    times = [now - timedelta(minutes=STEP_MINUTES * i) for i in range(steps)][::-1]

    rows = []
    for k, (sid, lat, lon, f_pm, f_no2) in enumerate(SITES):
        offset = rng.integers(0, len(hist))
        for i, ts in enumerate(times):
            h = hist.iloc[(offset + i // 6) % len(hist)]  # le CSV est horaire
            noise = rng.normal(1.0, 0.08, 4)
            pm25 = max(0.5, h.pm2_5 * f_pm * noise[0])
            pm10 = max(pm25 + 0.5, h.pm10 * f_pm * noise[1])
            no2 = max(0.5, h.no2 * f_no2 * noise[2])
            o3 = max(1.0, h.o3 * noise[3])
            if rng.random() < 0.02:  # épisode de pollution ponctuel
                pm25 *= 3.0
                pm10 *= 2.5
            rows.append({
                "sensor_id": sid, "timestamp": ts, "latitude": lat, "longitude": lon,
                "pm2_5": round(pm25, 2), "pm10": round(pm10, 2), "no2": round(no2, 2),
                "o3": round(o3, 2), "temperature": round(h.temperature + rng.normal(0, 0.5), 1),
                "humidity": round(min(100.0, max(5.0, h.humidity + rng.normal(0, 2))), 1),
                "status": "demo",
            })
    mesures = pd.DataFrame(rows)
    mesures["anomaly_rules"] = mesures.apply(_regles, axis=1)
    mesures["is_anomaly"] = mesures["anomaly_rules"].notna()
    mesures["processed_at"] = (mesures["timestamp"] + pd.to_timedelta(
        rng.uniform(20, 600, len(mesures)), unit="s")).clip(upper=pd.Timestamp(now))

    # Un lot ETL toutes les 10 minutes, une ligne par capteur
    stats, qualite = [], []
    for ts, lot in mesures.groupby("timestamp"):
        batch_id = "demo-" + ts.strftime("%Y%m%d%H%M")
        batch_time = lot["processed_at"].max()
        for _, r in lot.iterrows():
            invalid = int(rng.random() < 0.01)
            meteo_null = int(rng.random() < 0.01)
            raw = 1 + invalid
            stats.append({
                "batch_id": batch_id, "sensor_id": r.sensor_id, "batch_time": batch_time,
                "record_count": 1, "anomaly_count": int(r.is_anomaly),
                **{f"{s}_{c}": r[c] for c in POLLUTANTS for s in ["avg", "median", "min", "peak"]},
                **{f"std_{c}": 0.0 for c in POLLUTANTS},
                "avg_temperature": r.temperature, "avg_humidity": r.humidity,
            })
            validity = 1 / raw
            issues = [f"validite {validity:.0%} < 80%"] if validity < 0.8 else []
            if invalid:
                issues.append("1 valeur(s) hors bornes physiques")
            qualite.append({
                "batch_id": batch_id, "batch_time": batch_time, "sensor_id": r.sensor_id,
                "raw_count": raw, "null_count": 0, "meteo_null_count": meteo_null,
                "invalid_count": invalid, "duplicate_count": 0, "clean_count": 1,
                "anomaly_count": int(r.is_anomaly), "completeness_rate": 1.0,
                "validity_rate": validity, "anomaly_rate": float(r.is_anomaly),
                "status": "CRITICAL" if validity < 0.8 else "OK",
                "issues": "; ".join(issues) or None,
            })
    return mesures, pd.DataFrame(stats), pd.DataFrame(qualite)


def purger(engine) -> None:
    with engine.begin() as conn:
        n1 = conn.execute(text("DELETE FROM air_quality_measurements WHERE status = 'demo'")).rowcount
        n2 = conn.execute(text("DELETE FROM air_quality_batch_metrics WHERE batch_id LIKE 'demo-%'")).rowcount
        n3 = conn.execute(text("DELETE FROM data_quality_metrics WHERE batch_id LIKE 'demo-%'")).rowcount
    print(f"Supprimé : {n1} mesures, {n2} statistiques de lot, {n3} lignes de qualité (démo).")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--days", type=int, default=5, help="nombre de jours à générer (défaut 5)")
    parser.add_argument("--purge", action="store_true", help="supprime les données de démo")
    args = parser.parse_args()

    engine = _engine()
    purger(engine)
    if args.purge:
        return

    mesures, stats, qualite = generer(args.days)
    mesures.to_sql("air_quality_measurements", engine, if_exists="append", index=False, chunksize=2000)
    stats.to_sql("air_quality_batch_metrics", engine, if_exists="append", index=False, chunksize=2000)
    qualite.to_sql("data_quality_metrics", engine, if_exists="append", index=False, chunksize=2000)
    print(f"Inséré : {len(mesures)} mesures ({int(mesures.is_anomaly.sum())} anomalies, "
          f"{mesures.is_anomaly.mean():.1%}), {len(stats)} statistiques, {len(qualite)} lignes de qualité.")


if __name__ == "__main__":
    main()
