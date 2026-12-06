"""
Sandbox 3: Deep Learning Reconstruction Autoencoder for Anomaly Detection.
Runs in an isolated Docker container against the shared read-only historical dataset.
"""

import os
import sys
import time
import joblib
import numpy as np
import torch
import torch.nn as nn
import torch.optim as optim
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score

sys.path.append(os.path.abspath(os.path.dirname(__file__)))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../..")))

from src.sandboxes.common.data_loader import load_anomaly_dataset
from src.sandboxes.common.mlflow_utils import ExperimentTracker


class AutoencoderNet(nn.Module):
    def __init__(self, input_dim: int):
        super().__init__()
        self.encoder = nn.Sequential(
            nn.Linear(input_dim, 8),
            nn.ReLU(),
            nn.Linear(8, 3),
            nn.ReLU(),
        )
        self.decoder = nn.Sequential(
            nn.Linear(3, 8),
            nn.ReLU(),
            nn.Linear(8, input_dim),
        )

    def forward(self, x):
        return self.decoder(self.encoder(x))


def main():
    print("=" * 60)
    print("🚀 SANDBOX 3: DEEP AUTOENCODER (ANOMALY DETECTION)")
    print("=" * 60)

    data_file = os.getenv("DATA_PATH", "/data")
    if os.path.isdir(data_file):
        data_file = os.path.join(data_file, "openaq_history.csv")

    X_train, X_test, y_train, y_test = load_anomaly_dataset(filepath=data_file)
    print(f"Loaded Historical Data: {len(X_train)} train, {len(X_test)} test samples.")

    scaler = StandardScaler()
    normal_mask = y_train == 0
    X_train_normal = scaler.fit_transform(X_train[normal_mask])
    X_test_scaled = scaler.transform(X_test)

    input_dim = X_train.shape[1]
    epochs = 40
    lr = 0.01
    params = {
        "mechanism": "deep_autoencoder",
        "input_dim": input_dim,
        "latent_dim": 3,
        "epochs": epochs,
        "lr": lr,
    }

    torch.manual_seed(42)
    device = torch.device("cpu")
    model = AutoencoderNet(input_dim=input_dim).to(device)
    criterion = nn.MSELoss()
    optimizer = optim.Adam(model.parameters(), lr=lr)

    X_tensor = torch.tensor(X_train_normal, dtype=torch.float32).to(device)

    t0 = time.time()
    model.train()
    for _ in range(epochs):
        optimizer.zero_grad()
        outputs = model(X_tensor)
        loss = criterion(outputs, X_tensor)
        loss.backward()
        optimizer.step()
    train_time_ms = (time.time() - t0) * 1000.0

    # Derive reconstruction threshold from training normal MSE (no test leakage)
    model.eval()
    with torch.no_grad():
        train_recon = model(X_tensor)
        train_normal_mse = torch.mean(torch.square(X_tensor - train_recon), dim=1).numpy()
        threshold = float(np.percentile(train_normal_mse, 95))

        t1 = time.time()
        test_tensor = torch.tensor(X_test_scaled, dtype=torch.float32).to(device)
        test_recon = model(test_tensor)
        test_mse = torch.mean(torch.square(test_tensor - test_recon), dim=1).numpy()
        inference_time_ms = ((time.time() - t1) / len(X_test)) * 1000.0

    preds = (test_mse > threshold).astype(int)

    metrics = {
        "accuracy": float(accuracy_score(y_test, preds)),
        "precision": float(precision_score(y_test, preds, zero_division=0)),
        "recall": float(recall_score(y_test, preds, zero_division=0)),
        "f1_score": float(f1_score(y_test, preds, zero_division=0)),
        "roc_auc": float(roc_auc_score(y_test, test_mse)),
        "latency_per_sample_ms": float(inference_time_ms),
        "train_time_ms": float(train_time_ms),
        "threshold": threshold,
    }

    reports_dir = os.getenv("REPORTS_DIR", os.path.join(os.path.dirname(__file__), "reports"))
    models_dir = os.getenv("MODELS_DIR", os.path.join(os.path.dirname(__file__), "models"))

    # Remote MLflow logging is commented out in common/mlflow_utils.py (local JSON reporting only)
    tracker = ExperimentTracker("anomaly_detection", log_dir=reports_dir)
    tracker.log_run(
        run_name="autoencoder_anomaly",
        params=params,
        metrics=metrics,
        tags={
            "sandbox": "sandbox_autoencoder",
            "algorithm": "deep_autoencoder",
            "type": "deep_learning",
        },
        model_artifact=model,
        flavor="pytorch",
    )

    os.makedirs(models_dir, exist_ok=True)
    out_path = os.path.join(models_dir, "autoencoder_anomaly.joblib")
    bundle = {
        "type": "autoencoder",
        "state_dict": model.state_dict(),
        "scaler": scaler,
        "threshold": threshold,
        "input_dim": input_dim,
    }
    joblib.dump(bundle, out_path)

    print(
        f"Result -> Acc: {metrics['accuracy']:.4f} | F1: {metrics['f1_score']:.4f} | "
        f"Prec: {metrics['precision']:.4f} | Rec: {metrics['recall']:.4f} | "
        f"ROC-AUC: {metrics['roc_auc']:.4f} | Latency: {metrics['latency_per_sample_ms']:.3f} ms"
    )
    print(f"Saved candidate artifact to {out_path}")


if __name__ == "__main__":
    main()
