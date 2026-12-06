"""
Experiment Tracking Utilities.
Logs sandbox parameters, metrics, and tags as local JSON reports.
Remote MLflow Tracking is commented out until mlflow_server is deployed in PROD.
"""

import os
import json
import time
from typing import Dict, Any, Optional

# --- MLflow Tracking (uncomment when mlflow_server is running) ---
# try:
#     import mlflow
#     import mlflow.sklearn
#     import mlflow.pytorch
#     MLFLOW_AVAILABLE = True
# except ImportError:
#     MLFLOW_AVAILABLE = False


class ExperimentTracker:
    def __init__(self, experiment_name: str, log_dir: Optional[str] = None):
        self.experiment_name = experiment_name

        # --- MLflow Tracking (uncomment when mlflow_server is running) ---
        # self.tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow_server:5000")
        # self.use_mlflow = False
        # if MLFLOW_AVAILABLE:
        #     try:
        #         mlflow.set_tracking_uri(self.tracking_uri)
        #         mlflow.set_experiment(self.experiment_name)
        #         self.use_mlflow = True
        #     except Exception as e:
        #         print(f"[MLflowTracker] MLflow tracking server unreachable at {self.tracking_uri}. Falling back to local logging. ({e})")
        #         self.use_mlflow = False
        # else:
        #     print("[MLflowTracker] MLflow package not installed. Using local logging.")

        self.local_log_dir = (
            log_dir
            or os.getenv("REPORTS_DIR")
            or os.path.join("reports", "benchmarks", experiment_name)
        )
        os.makedirs(self.local_log_dir, exist_ok=True)

    def log_run(
        self,
        run_name: str,
        params: Dict[str, Any],
        metrics: Dict[str, float],
        tags: Optional[Dict[str, str]] = None,
        model_artifact: Optional[Any] = None,
        flavor: str = "sklearn"
    ):
        timestamp = time.strftime("%Y%m%d-%H%M%S")
        tags = tags or {}
        tags["timestamp"] = timestamp

        # Local JSON logging
        record = {
            "run_name": run_name,
            "params": params,
            "metrics": metrics,
            "tags": tags
        }
        record_file = os.path.join(self.local_log_dir, f"{run_name}_{timestamp}.json")
        with open(record_file, "w") as f:
            json.dump(record, f, indent=2)
        print(f"[LocalLog] Run recorded locally at: {record_file}")

        # --- MLflow Tracking (uncomment when mlflow_server is running) ---
        # if self.use_mlflow:
        #     try:
        #         with mlflow.start_run(run_name=run_name):
        #             mlflow.set_tags(tags)
        #             mlflow.log_params(params)
        #             mlflow.log_metrics(metrics)
        #             if model_artifact is not None:
        #                 if flavor == "sklearn":
        #                     mlflow.sklearn.log_model(model_artifact, artifact_path="model")
        #                 elif flavor == "pytorch":
        #                     mlflow.pytorch.log_model(model_artifact, artifact_path="model")
        #         print(f"[MLflow] Successfully logged run: {run_name} to {self.tracking_uri}")
        #     except Exception as e:
        #         print(f"[MLflow] Warning: Failed to log run to remote MLflow: {e}")
