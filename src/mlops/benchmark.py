"""Replay sandbox experiments without changing the production registry."""
import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import joblib
import mlflow
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.metrics import confusion_matrix, f1_score, precision_score, recall_score, roc_auc_score
from xgboost import XGBClassifier

from src.sandboxes.common.data_loader import load_anomaly_dataset

DATA = Path(__file__).resolve().parents[2] / "data/historical/openaq_history.csv"


def evaluate(model, train, test, y_train, y_test):
    if isinstance(model, IsolationForest):
        model.fit(train)
        labels = (model.predict(test) == -1).astype(int)
        scores = -model.decision_function(test)
    else:
        model.fit(train, y_train)
        labels = model.predict(test)
        scores = model.predict_proba(test)[:, 1]
    metrics = {
        "precision": precision_score(y_test, labels, zero_division=0),
        "recall": recall_score(y_test, labels, zero_division=0),
        "f1": f1_score(y_test, labels, zero_division=0),
        "roc_auc": roc_auc_score(y_test, scores),
    }
    return metrics, confusion_matrix(y_test, labels, labels=[0, 1]).tolist()


def main():
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    mlflow.set_experiment("AQ-20-historical-benchmark")
    data = load_anomaly_dataset(str(DATA))
    train, test, _, _ = data
    params = dict(n_estimators=100, random_state=42, n_jobs=1)
    models = [
        IsolationForest(contamination=0.05, **params),
        RandomForestClassifier(class_weight="balanced", **params),
        XGBClassifier(max_depth=4, learning_rate=0.1, **params),
    ]
    for model in models:
        name = type(model).__name__
        with mlflow.start_run(run_name=name) as run:
            mlflow.log_params(dict(algorithm=name, train_rows=len(train), test_rows=len(test),
                                   split="chronological_80_20", features=",".join(train.columns),
                                   dataset_sha256=hashlib.sha256(DATA.read_bytes()).hexdigest()))
            mlflow.log_params({k: v for k, v in model.get_params().items() if v is not None})
            mlflow.set_tag("labels", "Shared loader: threshold rules + seeded spikes; inputs overlap rules")
            metrics, matrix = evaluate(model, *data)
            mlflow.log_metrics(metrics)
            mlflow.log_dict({"labels": [0, 1], "rows": "actual", "columns": "predicted",
                             "counts": matrix}, "confusion_matrix.json")
            with TemporaryDirectory() as tmp:
                path = Path(tmp) / "model.joblib"
                joblib.dump(model, path, compress=3)
                mlflow.log_artifact(str(path))
            print(name, run.info.run_id, metrics)


if __name__ == "__main__":
    main()
