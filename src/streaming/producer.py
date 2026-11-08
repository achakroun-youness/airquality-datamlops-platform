import os
import json
import time
import requests
from datetime import datetime
from kafka import KafkaProducer

KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_NAME = os.getenv("KAFKA_RAW_TOPIC", "raw_data")

# Real coordinates for strategic monitoring zones across Agadir
AGADIR_STATIONS = [
    {"sensor_id": "AGADIR_CENTRE_VILLE", "lat": 30.4278, "lon": -9.5981},
    {"sensor_id": "AGADIR_PORT_ANZA", "lat": 30.4485, "lon": -9.6412},
    {"sensor_id": "AGADIR_TIKKIOUIN_IND", "lat": 30.3982, "lon": -9.5134},
]

# Connect to Kafka broker
producer = None
while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_SERVER],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        print("Successfully connected to Kafka broker!")
    except Exception as e:
        print(f"Waiting for Kafka broker... ({e})")
        time.sleep(3)


def fetch_agadir_live_data(lat, lon):
    air_url = (
        f"https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={lat}&longitude={lon}"
        f"&current=pm10,pm2_5,nitrogen_dioxide,ozone"
    )
    weather_url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        f"&current=temperature_2m,relative_humidity_2m"
    )

    air_res = requests.get(air_url, timeout=5).json()
    weather_res = requests.get(weather_url, timeout=5).json()

    current_air = air_res.get("current", {})
    current_weather = weather_res.get("current", {})

    return {
        "pm2_5": float(current_air.get("pm2_5", 14.0)),
        "pm10": float(current_air.get("pm10", 22.0)),
        "no2": float(current_air.get("nitrogen_dioxide", 15.0)),
        "o3": float(current_air.get("ozone", 45.0)),
        "temperature": float(current_weather.get("temperature_2m", 21.0)),
        "humidity": float(current_weather.get("relative_humidity_2m", 60.0)),
    }


print("Ingesting live real-world metrics from Agadir stations...")

try:
    while True:
        for station in AGADIR_STATIONS:
            try:
                metrics = fetch_agadir_live_data(station["lat"], station["lon"])
                payload = {
                    "sensor_id": station["sensor_id"],
                    "timestamp": datetime.utcnow().isoformat() + "Z",
                    "location": {"lat": station["lat"], "lon": station["lon"]},
                    "measurements": metrics,
                    "status": "active",
                }
                producer.send(TOPIC_NAME, value=payload)
                print(f"[{station['sensor_id']}] Sent: {metrics}")
            except Exception as err:
                print(f"Failed to fetch data for {station['sensor_id']}: {err}")

        time.sleep(10)
except KeyboardInterrupt:
    print("Producer stopped.")
    producer.close()