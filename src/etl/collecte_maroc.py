"""
Collecte des mesures Open-Meteo pour 10 sites au Maroc et publication dans Kafka (raw_data).
Script execute par le DAG Airflow `eayy_collecte_maroc_kafka`.

Les valeurs manquantes renvoyees par l'API restent a None : c'est l'ETL Spark
qui les mesure (qualite des donnees) et decide quoi en faire.
"""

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

# Sites choisis pour avoir des profils differents (trafic, industrie, desert, cote)
STATIONS_MAROC = [
    {"sensor_id": "AGADIR_CENTRE", "lat": 30.4278, "lon": -9.5981},
    {"sensor_id": "CASABLANCA_CENTRE", "lat": 33.5731, "lon": -7.5898},
    {"sensor_id": "CASABLANCA_AIN_SEBAA", "lat": 33.6061, "lon": -7.5300},
    {"sensor_id": "RABAT_CENTRE", "lat": 34.0209, "lon": -6.8416},
    {"sensor_id": "MARRAKECH_CENTRE", "lat": 31.6295, "lon": -7.9811},
    {"sensor_id": "TANGER_PORT", "lat": 35.7595, "lon": -5.8340},
    {"sensor_id": "FES_CENTRE", "lat": 34.0181, "lon": -5.0078},
    {"sensor_id": "SAFI_INDUSTRIEL", "lat": 32.2994, "lon": -9.2372},
    {"sensor_id": "OUARZAZATE", "lat": 30.9335, "lon": -6.9370},
    {"sensor_id": "LAAYOUNE", "lat": 27.1253, "lon": -13.1625},
]
SENSOR_IDS = [s["sensor_id"] for s in STATIONS_MAROC]


def _valeur(bloc: dict, cle: str):
    val = bloc.get(cle)
    return float(val) if val is not None else None


def recuperer_mesures() -> list[dict]:
    """Recupere les mesures courantes (qualite de l'air + meteo). Un site en echec est ignore."""
    payloads: list[dict] = []
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for station in STATIONS_MAROC:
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
        log.info("Site %s -> %s", station["sensor_id"], payload["measurements"])

    if not payloads:
        raise RuntimeError("Aucune mesure recuperee depuis Open-Meteo (tous les sites en echec).")
    return payloads


def publier_vers_kafka(payloads: list[dict]) -> int:
    """Envoie les messages JSON vers le topic Kafka `raw_data`."""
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

    log.info("%d/%d sites publies dans Kafka '%s'.", len(payloads), len(STATIONS_MAROC), KAFKA_RAW_TOPIC)
    return len(payloads)


def main() -> None:
    publier_vers_kafka(recuperer_mesures())


if __name__ == "__main__":
    main()
