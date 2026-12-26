"""
Collecte des mesures Open-Meteo pour 10 sites au Maroc et publication dans Kafka (raw_data).
Supporte la collecte parallele par zone (`--zone nord`, `--zone sud`, ou `--zone all`).
Execute par le DAG Airflow unifie `eayy_etl_spark_pg`.

Les valeurs manquantes renvoyees par l'API restent a None : c'est l'ETL Spark (Silver)
qui les mesure (qualite des donnees) et decide quoi en faire.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw_data")

# Sites repartis en 2 zones (nord / sud) pour permettre la collecte en parallele dans Airflow
STATIONS_MAROC = [
    {"sensor_id": "CASABLANCA_CENTRE", "lat": 33.5731, "lon": -7.5898, "zone": "nord"},
    {"sensor_id": "CASABLANCA_AIN_SEBAA", "lat": 33.6061, "lon": -7.5300, "zone": "nord"},
    {"sensor_id": "RABAT_CENTRE", "lat": 34.0209, "lon": -6.8416, "zone": "nord"},
    {"sensor_id": "TANGER_PORT", "lat": 35.7595, "lon": -5.8340, "zone": "nord"},
    {"sensor_id": "FES_CENTRE", "lat": 34.0181, "lon": -5.0078, "zone": "nord"},
    {"sensor_id": "AGADIR_CENTRE", "lat": 30.4278, "lon": -9.5981, "zone": "sud"},
    {"sensor_id": "MARRAKECH_CENTRE", "lat": 31.6295, "lon": -7.9811, "zone": "sud"},
    {"sensor_id": "SAFI_INDUSTRIEL", "lat": 32.2994, "lon": -9.2372, "zone": "sud"},
    {"sensor_id": "OUARZAZATE", "lat": 30.9335, "lon": -6.9370, "zone": "sud"},
    {"sensor_id": "LAAYOUNE", "lat": 27.1253, "lon": -13.1625, "zone": "sud"},
]
SENSOR_IDS = [s["sensor_id"] for s in STATIONS_MAROC]


def _valeur(bloc: dict, cle: str):
    val = bloc.get(cle)
    return float(val) if val is not None else None


def stations_par_zone(zone: str = "all") -> list[dict]:
    if zone == "all":
        return list(STATIONS_MAROC)
    return [s for s in STATIONS_MAROC if s["zone"] == zone]


def recuperer_mesures(zone: str = "all") -> list[dict]:
    """Recupere les mesures courantes (qualite de l'air + meteo) pour la zone demandee."""
    stations = stations_par_zone(zone)
    if not stations:
        raise ValueError(f"Zone inconnue : {zone!r}")

    payloads: list[dict] = []
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for station in stations:
        lat, lon = station["lat"], station["lon"]
        try:
            air_res = requests.get(
                "https://air-quality-api.open-meteo.com/v1/air-quality",
                params={"latitude": lat, "longitude": lon, "current": "pm10,pm2_5,nitrogen_dioxide,ozone"},
                timeout=10,
            )
            air_res.raise_for_status()
            weather_res = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={"latitude": lat, "longitude": lon, "current": "temperature_2m,relative_humidity_2m"},
                timeout=10,
            )
            weather_res.raise_for_status()
        except requests.RequestException as err:
            log.warning("Site %s ignore (API en echec) : %s", station["sensor_id"], err)
            continue

        air = air_res.json().get("current", {})
        meteo = weather_res.json().get("current", {})

        payload = {
            "sensor_id": station["sensor_id"],
            "timestamp": now_iso,
            "location": {"lat": lat, "lon": lon},
            "measurements": {
                "pm2_5": _valeur(air, "pm2_5"),
                "pm10": _valeur(air, "pm10"),
                "no2": _valeur(air, "nitrogen_dioxide"),
                "o3": _valeur(air, "ozone"),
                "temperature": _valeur(meteo, "temperature_2m"),
                "humidity": _valeur(meteo, "relative_humidity_2m"),
            },
            "status": "active",
        }
        payloads.append(payload)
        log.info("[%s] Site %s -> %s", zone, station["sensor_id"], payload["measurements"])

    if not payloads:
        raise RuntimeError(f"Aucune mesure recuperee depuis Open-Meteo (zone={zone}).")
    return payloads


def publier_vers_kafka(payloads: list[dict], zone: str = "all") -> int:
    """Envoie les messages JSON vers le topic Kafka `raw_data`."""
    total_attendu = len(stations_par_zone(zone))
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    try:
        for record in payloads:
            producer.send(KAFKA_RAW_TOPIC, key=record["sensor_id"], value=record).get(timeout=10)
        producer.flush()
    finally:
        producer.close()

    log.info("[%s] %d/%d sites publies dans Kafka '%s'.", zone, len(payloads), total_attendu, KAFKA_RAW_TOPIC)
    return len(payloads)


def main() -> None:
    parser = argparse.ArgumentParser(description="Collecte Open-Meteo Maroc -> Kafka raw_data")
    parser.add_argument("--zone", choices=["nord", "sud", "all"], default="all")
    args = parser.parse_args()
    publier_vers_kafka(recuperer_mesures(args.zone), zone=args.zone)


if __name__ == "__main__":
    main()
