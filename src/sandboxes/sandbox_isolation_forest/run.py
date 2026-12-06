"""
Sandbox 1: Unsupervised Anomaly Detection using Isolation Forest.
Runs in an isolated Docker container against the shared read-only historical dataset.
"""

import os
import sys
import time
import joblib
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score

sys.path.append(os.path.abspath(os.path.dirname(__file__)))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../..")))

from src.sandboxes.common.data_loader import load_anomaly_dataset
from src.sandboxes.common.mlflow_utils import ExperimentTracker


def main():
    print("=" * 60)
    print("🚀 SANDBOX 1: ISOLATION FOREST (ANOMALY DETECTION)")
    print("=" * 60)

    data_file = os.getenv("DATA_PATH", "/data")
    if os.path.isdir(data_file):
        data_file = os.path.join(data_file, "openaq_history.csv")

    X_train, X_test, y_train, y_test = load_anomaly_dataset(filepath=data_file)
    print(f"Loaded Historical Data: {len(X_train)} train, {len(X_test)} test samples.")

    params = {
        "mechanism": "isolation_forest",
        "contamination": 0.06,
        "n_estimators": 100,
        "random_state": 42,
    }
    model = IsolationForest(
        n_estimators=params["n_estimators"],
        contamination=params["contamination"],
        random_state=params["random_state"],
    )

    t0 = time.time()
    model.fit(X_train)
    train_time_ms = (time.time() - t0) * 1000.0

    t1 = time.time()
    preds_raw = model.predict(X_test)
    inference_time_ms = ((time.time() - t1) / len(X_test)) * 1000.0
    preds = np.where(preds_raw == -1, 1, 0)
    scores = -model.decision_function(X_test)

    metrics = {
        "accuracy": float(accuracy_score(y_test, preds)),
        "precision": float(precision_score(y_test, preds, zero_division=0)),
        "recall": float(recall_score(y_test, preds, zero_division=0)),
        "f1_score": float(f1_score(y_test, preds, zero_division=0)),
        "roc_auc": float(roc_auc_score(y_test, scores)),
        "latency_per_sample_ms": float(inference_time_ms),
        "train_time_ms": float(train_time_ms),
    }

    reports_dir = os.getenv("REPORTS_DIR", os.path.join(os.path.dirname(__file__), "reports"))
    models_dir = os.getenv("MODELS_DIR", os.path.join(os.path.dirname(__file__), "models"))

    # Remote MLflow logging is commented out in common/mlflow_utils.py (local JSON reporting only)
    tracker = ExperimentTracker("anomaly_detection", log_dir=reports_dir)
    tracker.log_run(
        run_name="isolation_forest",
        params=params,
        metrics=metrics,
        tags={
            "sandbox": "sandbox_isolation_forest",
            "algorithm": "isolation_forest",
            "type": "unsupervised",
        },
        model_artifact=model,
    )

    os.makedirs(models_dir, exist_ok=True)
    out_path = os.path.join(models_dir, "isolation_forest.joblib")
    joblib.dump(model, out_path)

    print(
        f"Result -> Acc: {metrics['accuracy']:.4f} | F1: {metrics['f1_score']:.4f} | "
        f"Prec: {metrics['precision']:.4f} | Rec: {metrics['recall']:.4f} | "
        f"ROC-AUC: {metrics['roc_auc']:.4f} | Latency: {metrics['latency_per_sample_ms']:.3f} ms"
    )
    print(f"Saved candidate artifact to {out_path}")


if __name__ == "__main__":
    main()
