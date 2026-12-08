"""
Historique des entraînements dans PostgreSQL (`model_training_runs`).

Chaque exécution du DAG quotidien y écrit une ligne : métriques du challenger,
métrique du champion, décision de promotion et version déployée. Cette table
alimente le tableau de bord Grafana « Performance des modèles » (AQ-25) : MLflow
garde sa propre base, que Grafana ne lit pas.
"""
from __future__ import annotations

import os
from typing import Any

DDL = """
CREATE TABLE IF NOT EXISTS model_training_runs (
    id SERIAL PRIMARY KEY,
    trained_at TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
    dag_run_id VARCHAR(250),
    mlflow_run_id VARCHAR(64),
    model_name VARCHAR(100),
    algorithm VARCHAR(100),
    n_rows INT,
    accuracy DOUBLE PRECISION,
    f1 DOUBLE PRECISION,
    precision_score DOUBLE PRECISION,
    recall DOUBLE PRECISION,
    roc_auc DOUBLE PRECISION,
    champion_version VARCHAR(20),
    champion_f1 DOUBLE PRECISION,
    promoted BOOLEAN NOT NULL DEFAULT FALSE,
    deployed_version VARCHAR(20)
)
"""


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


def enregistrer_run(
    dag_run_id: str,
    model_name: str,
    train: dict[str, Any],
    comparison: dict[str, Any] | None,
    deploy: dict[str, Any] | None,
) -> None:
    from sqlalchemy import text

    metrics = train.get("metrics", {})
    params = train.get("params", {})
    row = {
        "dag_run_id": dag_run_id,
        "mlflow_run_id": train["run_id"],
        "model_name": model_name,
        "algorithm": params.get("algorithm", "xgboost_classifier"),
        "n_rows": int(params["n_rows"]) if "n_rows" in params else None,
        "accuracy": metrics.get("accuracy"),
        "f1": metrics.get("f1"),
        "precision_score": metrics.get("precision"),
        "recall": metrics.get("recall"),
        "roc_auc": metrics.get("roc_auc"),
        "champion_version": (comparison or {}).get("champion_version"),
        "champion_f1": (comparison or {}).get("champion_value"),
        "promoted": deploy is not None,
        "deployed_version": (deploy or {}).get("version"),
    }
    cols = ", ".join(row)
    vals = ", ".join(f":{c}" for c in row)
    engine = _engine()
    try:
        with engine.begin() as conn:
            conn.execute(text(DDL))
            conn.execute(text(f"INSERT INTO model_training_runs ({cols}) VALUES ({vals})"), row)
    finally:
        engine.dispose()
