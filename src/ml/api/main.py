"""
FastAPI Real-Time Anomaly Detection Microservice.

Model loading order:
  1. MLflow Model Registry: `models:/air_quality_anomaly_model@production`
     (trained and promoted by the Airflow DAG `daily_air_quality_pipeline`)
  2. Local champion file in models/production/ (fallback if MLflow is unreachable)
  3. WHO-threshold rules (last-resort circuit breaker)

Airflow calls POST /models/reload after promoting a new model.
"""

import os
import json
from datetime import datetime

try:
    import joblib
except ImportError:
    import pickle as joblib

from fastapi import FastAPI
from pydantic import BaseModel, Field

app = FastAPI(
    title="Air Quality Real-Time Anomaly Detection API",
    description="Serves the promoted Anomaly Detection Champion model for real-time IoT scoring.",
    version="1.0.0",
)

MODELS = {
    "anomaly": None,
    "champion_algorithm": "uninitialized",
    "source": "none",
    "status": "uninitialized",
}

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MLFLOW_MODEL_URI = os.getenv("MLFLOW_MODEL_URI", "models:/air_quality_anomaly_model@production")

ANOMALY_MODEL_PATH = os.getenv(
    "ANOMALY_MODEL_PATH", "models/production/anomaly_detector_prod.joblib"
)
MANIFEST_PATH = os.getenv(
    "PRODUCTION_MANIFEST_PATH", "models/production/production_manifest.json"
)


class SensorMeasurements(BaseModel):
    sensor_id: str = Field(..., example="STATION_3847229")
    timestamp: str = Field(..., example="2024-01-15T14:30:00Z")
    pm2_5: float = Field(..., example=18.5)
    pm10: float = Field(..., example=28.2)
    no2: float = Field(..., example=32.0)
    o3: float = Field(..., example=45.0)
    temperature: float = Field(..., example=21.5)
    humidity: float = Field(..., example=60.0)


class AnomalyResponse(BaseModel):
    sensor_id: str
    timestamp: str
    is_anomaly: bool
    confidence_score: float
    champion_algorithm: str
    model_source: str


def _load_from_mlflow():
    """Loads the model carrying the `production` alias in the MLflow registry."""
    import mlflow
    import mlflow.sklearn
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    model = mlflow.sklearn.load_model(MLFLOW_MODEL_URI)

    label = MLFLOW_MODEL_URI
    if "@" in MLFLOW_MODEL_URI:
        name, alias = MLFLOW_MODEL_URI.replace("models:/", "").split("@", 1)
        version = MlflowClient().get_model_version_by_alias(name, alias)
        label = f"{name} v{version.version} ({type(model).__name__})"
    return model, label


def load_production_models():
    """Loads the production model: MLflow first, local champion file as fallback."""
    global MODELS

    try:
        model, label = _load_from_mlflow()
        MODELS.update(anomaly=model, champion_algorithm=label, source="mlflow", status="healthy")
        print(f"[API] Loaded MLflow production model: {label}")
        return True
    except Exception as err:
        print(f"[API] MLflow model unavailable ({err}). Trying local champion file.")

    MODELS["anomaly"] = None
    loaded_anomaly = False
    champion_algorithm = "rule_based_fallback"

    if os.path.exists(MANIFEST_PATH):
        try:
            with open(MANIFEST_PATH, "r", encoding="utf-8") as f:
                manifest = json.load(f)
            champion_algorithm = manifest.get("champion_algorithm", champion_algorithm)
        except Exception as err:
            print(f"[API] Failed to read production manifest: {err}")

    if os.path.exists(ANOMALY_MODEL_PATH):
        try:
            MODELS["anomaly"] = joblib.load(ANOMALY_MODEL_PATH)
            loaded_anomaly = True
            print(
                f"[API] Loaded Anomaly Champion ({champion_algorithm}) from: {ANOMALY_MODEL_PATH}"
            )
        except Exception as err:
            print(f"[API] Failed to load anomaly model: {err}")
            MODELS["anomaly"] = None

    MODELS["champion_algorithm"] = champion_algorithm if loaded_anomaly else "rule_based_fallback"
    MODELS["source"] = "local_file" if loaded_anomaly else "rules"
    MODELS["status"] = "healthy"
    return loaded_anomaly


def _mlflow_features(model, payload: "SensorMeasurements"):
    """Builds the feature frame expected by the MLflow model (same columns as training)."""
    import pandas as pd

    try:
        hour = datetime.fromisoformat(payload.timestamp.replace("Z", "+00:00")).hour
    except ValueError:
        hour = datetime.utcnow().hour
    available = {
        "pm2_5": payload.pm2_5, "pm10": payload.pm10, "no2": payload.no2, "o3": payload.o3,
        "temperature": payload.temperature, "humidity": payload.humidity, "hour": hour,
    }
    columns = list(getattr(model, "feature_names_in_", ["no2", "o3", "temperature", "humidity", "hour"]))
    return pd.DataFrame([[available[c] for c in columns]], columns=columns)


@app.on_event("startup")
def startup_event():
    load_production_models()


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "anomaly_detector_loaded": MODELS["anomaly"] is not None,
        "champion_algorithm": MODELS["champion_algorithm"],
        "model_source": MODELS["source"],
    }


@app.post("/predict/anomaly", response_model=AnomalyResponse)
def predict_anomaly(payload: SensorMeasurements):
    """Real-time anomaly scoring endpoint."""
    features = [[
        payload.pm2_5,
        payload.pm10,
        payload.no2,
        payload.o3,
        payload.temperature,
        payload.humidity,
    ]]

    if MODELS["anomaly"] is not None:
        try:
            model = MODELS["anomaly"]
            if MODELS["source"] == "mlflow":
                features = _mlflow_features(model, payload)
            if hasattr(model, "predict_proba"):
                prob = float(model.predict_proba(features)[0][1])
                is_anom = bool(prob > 0.5)
            elif hasattr(model, "decision_function"):
                score = float(model.decision_function(features)[0])
                is_anom = bool(score < 0)
                prob = 0.9 if is_anom else 0.1
            elif isinstance(model, dict) and model.get("type") == "autoencoder":
                import numpy as np
                import torch
                import torch.nn as nn

                class _AENet(nn.Module):
                    def __init__(self, input_dim: int):
                        super().__init__()
                        self.encoder = nn.Sequential(
                            nn.Linear(input_dim, 8), nn.ReLU(), nn.Linear(8, 3), nn.ReLU()
                        )
                        self.decoder = nn.Sequential(
                            nn.Linear(3, 8), nn.ReLU(), nn.Linear(8, input_dim)
                        )

                    def forward(self, x):
                        return self.decoder(self.encoder(x))

                ae = _AENet(model["input_dim"])
                ae.load_state_dict(model["state_dict"])
                ae.eval()
                scaled = model["scaler"].transform(features)
                with torch.no_grad():
                    t = torch.tensor(scaled, dtype=torch.float32)
                    mse = float(torch.mean(torch.square(t - ae(t))).item())
                threshold = float(model["threshold"])
                is_anom = bool(mse > threshold)
                prob = float(min(1.0, mse / max(threshold, 1e-6) * 0.5))
            else:
                pred = model.predict(features)[0]
                is_anom = bool(pred == 1)
                prob = 1.0 if is_anom else 0.0

            return AnomalyResponse(
                sensor_id=payload.sensor_id,
                timestamp=payload.timestamp,
                is_anomaly=is_anom,
                confidence_score=prob,
                champion_algorithm=MODELS["champion_algorithm"],
                model_source=MODELS["source"],
            )
        except Exception as err:
            print(f"[API] Inference exception: {err}. Falling back to WHO baseline.")

    # Circuit Breaker / Rule-based Fallback (WHO limits exceedance)
    is_rule_anom = bool(payload.pm2_5 > 35.0 or payload.pm10 > 50.0 or payload.no2 > 90.0)
    return AnomalyResponse(
        sensor_id=payload.sensor_id,
        timestamp=payload.timestamp,
        is_anomaly=is_rule_anom,
        confidence_score=0.85 if is_rule_anom else 0.15,
        champion_algorithm="rule_based_fallback",
        model_source="rules",
    )


@app.post("/models/reload")
def reload_model_webhook():
    """Webhook triggered by Airflow when a new Champion model is promoted."""
    loaded_anom = load_production_models()
    return {
        "message": "Model cache reloaded successfully",
        "anomaly_loaded": loaded_anom,
        "champion_algorithm": MODELS["champion_algorithm"],
        "model_source": MODELS["source"],
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
