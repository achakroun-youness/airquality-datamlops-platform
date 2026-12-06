"""
Sandbox 2: Supervised Anomaly Detection using XGBoost Classifier.
Runs in an isolated Docker container against the shared read-only historical dataset.
"""

import os
import sys
import time
import joblib
from xgboost import XGBClassifier
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score

sys.path.append(os.path.abspath(os.path.dirname(__file__)))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../..")))

from src.sandboxes.common.data_loader import load_anomaly_dataset
from src.sandboxes.common.mlflow_utils import ExperimentTracker


def main():
    print("=" * 60)
    print("🚀 SANDBOX 2: XGBOOST CLASSIFIER (ANOMALY DETECTION)")
    print("=" * 60)

    data_file = os.getenv("DATA_PATH", "/data")
    if os.path.isdir(data_file):
        data_file = os.path.join(data_file, "openaq_history.csv")

    X_train, X_test, y_train, y_test = load_anomaly_dataset(filepath=data_file)
    print(f"Loaded Historical Data: {len(X_train)} train, {len(X_test)} test samples.")

    pos_count = max(1, int(sum(y_train)))
    neg_count = len(y_train) - pos_count
    scale_pos_weight = neg_count / pos_count

    params = {
        "mechanism": "xgboost_classifier",
        "n_estimators": 120,
        "max_depth": 4,
        "learning_rate": 0.05,
        "scale_pos_weight": float(scale_pos_weight),
        "random_state": 42,
    }
    model = XGBClassifier(
        n_estimators=params["n_estimators"],
        max_depth=params["max_depth"],
        learning_rate=params["learning_rate"],
        scale_pos_weight=params["scale_pos_weight"],
        random_state=params["random_state"],
        eval_metric="logloss",
    )

    t0 = time.time()
    model.fit(X_train, y_train)
    train_time_ms = (time.time() - t0) * 1000.0

    t1 = time.time()
    probs = model.predict_proba(X_test)[:, 1]
    inference_time_ms = ((time.time() - t1) / len(X_test)) * 1000.0
    preds = (probs > 0.5).astype(int)

    metrics = {
        "accuracy": float(accuracy_score(y_test, preds)),
        "precision": float(precision_score(y_test, preds, zero_division=0)),
        "recall": float(recall_score(y_test, preds, zero_division=0)),
        "f1_score": float(f1_score(y_test, preds, zero_division=0)),
        "roc_auc": float(roc_auc_score(y_test, probs)),
        "latency_per_sample_ms": float(inference_time_ms),
        "train_time_ms": float(train_time_ms),
    }

    reports_dir = os.getenv("REPORTS_DIR", os.path.join(os.path.dirname(__file__), "reports"))
    models_dir = os.getenv("MODELS_DIR", os.path.join(os.path.dirname(__file__), "models"))

    # Remote MLflow logging is commented out in common/mlflow_utils.py (local JSON reporting only)
    tracker = ExperimentTracker("anomaly_detection", log_dir=reports_dir)
    tracker.log_run(
        run_name="xgboost_anomaly",
        params=params,
        metrics=metrics,
        tags={
            "sandbox": "sandbox_xgboost",
            "algorithm": "xgboost_classifier",
            "type": "supervised",
        },
        model_artifact=model,
    )

    os.makedirs(models_dir, exist_ok=True)
    out_path = os.path.join(models_dir, "xgboost_anomaly.joblib")
    joblib.dump(model, out_path)

    print(
        f"Result -> Acc: {metrics['accuracy']:.4f} | F1: {metrics['f1_score']:.4f} | "
        f"Prec: {metrics['precision']:.4f} | Rec: {metrics['recall']:.4f} | "
        f"ROC-AUC: {metrics['roc_auc']:.4f} | Latency: {metrics['latency_per_sample_ms']:.3f} ms"
    )
    print(f"Saved candidate artifact to {out_path}")


if __name__ == "__main__":
    main()
