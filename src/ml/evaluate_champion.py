"""
Manual Sandbox Comparator & Production Promotion Tool (Human-in-the-Loop).
Scans each teammate's Anomaly Detection sandbox folder (reports/ and models/),
prints the comparison leaderboard (Accuracy, F1, Precision, Recall, ROC-AUC, Latency),
and ONLY promotes a model to Production when explicitly chosen by the user.
"""

import os
import sys
import glob
import json
import shutil
import argparse
from typing import Dict, List, Optional

# --- MLflow Model Registry (uncomment when mlflow_server is running) ---
# try:
#     import mlflow
#     from mlflow.tracking import MlflowClient
#     MLFLOW_AVAILABLE = True
# except ImportError:
#     MLFLOW_AVAILABLE = False


SANDBOXES_ROOT = "src/sandboxes"
PRODUCTION_DIR = "models/production"
PROD_MODEL_PATH = os.path.join(PRODUCTION_DIR, "anomaly_detector_prod.joblib")
MANIFEST_PATH = os.path.join(PRODUCTION_DIR, "production_manifest.json")
EXPECTED_SANDBOXES = [
    "sandbox_isolation_forest",
    "sandbox_xgboost",
    "sandbox_autoencoder",
]


def load_latest_sandbox_runs(sandboxes_root: str = SANDBOXES_ROOT) -> Dict[str, dict]:
    """Loads the latest benchmark JSON per sandbox from each sandbox's own reports/ folder."""
    latest_by_run = {}
    pattern = os.path.join(sandboxes_root, "sandbox_*", "reports", "*.json")

    for path in sorted(glob.glob(pattern)):
        try:
            with open(path, "r", encoding="utf-8") as f:
                record = json.load(f)
        except Exception as err:
            print(f"⚠️ Skipping unreadable benchmark file {path}: {err}")
            continue

        run_name = record.get("run_name")
        if not run_name:
            continue

        sandbox_dir = os.path.dirname(os.path.dirname(path))
        record["_sandbox_dir"] = sandbox_dir
        record["_sandbox_name"] = os.path.basename(sandbox_dir)

        ts = record.get("tags", {}).get("timestamp", "")
        prev = latest_by_run.get(run_name)
        if prev is None or ts >= prev.get("tags", {}).get("timestamp", ""):
            latest_by_run[run_name] = record

    return latest_by_run


def compare_sandboxes(sandboxes_root: str = SANDBOXES_ROOT) -> List[dict]:
    """Prints the cross-sandbox comparison leaderboard without modifying Production."""
    print("=" * 94)
    print("📊 ANOMALY DETECTION SANDBOXES — COMPARISON LEADERBOARD (DEV)")
    print("=" * 94)

    runs_by_name = load_latest_sandbox_runs(sandboxes_root)
    if not runs_by_name:
        raise FileNotFoundError(
            f"No benchmark JSONs found under {sandboxes_root}/sandbox_*/reports/. Run a sandbox first."
        )

    found_sandboxes = {rec["_sandbox_name"] for rec in runs_by_name.values()}
    missing = [sb for sb in EXPECTED_SANDBOXES if sb not in found_sandboxes]
    if missing:
        print(f"ℹ️  Sandboxes without benchmark reports yet: {', '.join(missing)}")

    ranked = sorted(
        runs_by_name.values(),
        key=lambda r: (
            r.get("metrics", {}).get("f1_score", 0.0),
            r.get("metrics", {}).get("accuracy", 0.0),
        ),
        reverse=True,
    )

    print("-" * 94)
    for idx, rec in enumerate(ranked, start=1):
        name = rec["run_name"]
        sb_name = rec["_sandbox_name"]
        m = rec.get("metrics", {})
        acc_val = m.get("accuracy")
        acc_str = f"{acc_val:.4f}" if isinstance(acc_val, (int, float)) else "  N/A "
        artifact_path = os.path.join(rec["_sandbox_dir"], "models", f"{name}.joblib")
        status = "artifact ready" if (os.path.exists(artifact_path) and os.path.getsize(artifact_path) > 0) else "no artifact yet"
        print(
            f"  [{idx}] {sb_name:<25} | {name:<19} | Acc: {acc_str} | F1: {m.get('f1_score', 0):.4f} | "
            f"Prec: {m.get('precision', 0):.4f} | Rec: {m.get('recall', 0):.4f} | "
            f"AUC: {m.get('roc_auc', 0):.4f} | Lat: {m.get('latency_per_sample_ms', 0):.3f} ms ({status})"
        )
    print("-" * 94)
    return ranked


def promote_model(selection: str, ranked: Optional[List[dict]] = None) -> dict:
    """Explicitly promotes the user-selected sandbox or run_name to Production."""
    if ranked is None:
        ranked = compare_sandboxes()

    selected = None
    for rec in ranked:
        if selection in (rec["_sandbox_name"], rec["run_name"]):
            selected = rec
            break

    if selected is None:
        available = ", ".join(f"{r['_sandbox_name']} ({r['run_name']})" for r in ranked)
        raise ValueError(f"Unknown selection '{selection}'. Available options: {available}")

    run_name = selected["run_name"]
    sandbox_name = selected["_sandbox_name"]
    candidate_path = os.path.join(selected["_sandbox_dir"], "models", f"{run_name}.joblib")
    if not os.path.exists(candidate_path) or os.path.getsize(candidate_path) == 0:
        raise FileNotFoundError(
            f"Model artifact not found or empty at {candidate_path}. "
            f"Run '{sandbox_name}' first to train and save its model."
        )

    os.makedirs(PRODUCTION_DIR, exist_ok=True)
    shutil.copyfile(candidate_path, PROD_MODEL_PATH)

    algorithm = (
        selected.get("params", {}).get("mechanism")
        or selected.get("tags", {}).get("algorithm")
        or run_name
    )
    metrics = selected.get("metrics", {})
    print(f"\n✅ Manually promoted: {run_name} ({algorithm}) from {sandbox_name}")
    print(f"✅ Copied artifact to: {PROD_MODEL_PATH}")

    # --- MLflow Model Registry (uncomment when mlflow_server is running) ---
    # tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow_server:5000")
    # if MLFLOW_AVAILABLE:
    #     try:
    #         mlflow.set_tracking_uri(tracking_uri)
    #         client = MlflowClient()
    #         versions = client.get_latest_versions("AirQualityAnomalyDetector")
    #         if versions:
    #             latest_version = versions[0].version
    #             client.transition_model_version_stage(
    #                 name="AirQualityAnomalyDetector",
    #                 version=latest_version,
    #                 stage="Production",
    #                 archive_existing_versions=True,
    #             )
    #             print(
    #                 f"Promoted MLflow model AirQualityAnomalyDetector v{latest_version} to 'Production'."
    #             )
    #     except Exception as err:
    #         print(f"MLflow server offline or unreachable ({err}). Promoted locally for FastAPI.")

    manifest = {
        "status": "active",
        "promoted_by": "manual_selection",
        "champion_algorithm": algorithm,
        "run_name": run_name,
        "source_sandbox": sandbox_name,
        "metrics": metrics,
        "anomaly_model": PROD_MODEL_PATH,
        "stage": "Production",
        "features": ["pm2_5", "pm10", "no2", "o3", "temperature", "humidity"],
    }
    with open(MANIFEST_PATH, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
    print(f"Generated production manifest at: {MANIFEST_PATH}\n")
    return manifest


def main():
    parser = argparse.ArgumentParser(
        description="Compare Anomaly Detection sandboxes and manually promote a chosen model to Production."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--compare-only",
        action="store_true",
        help="Display the sandbox leaderboard and exit without modifying Production.",
    )
    group.add_argument(
        "--promote",
        type=str,
        metavar="SANDBOX_OR_RUN",
        help="Manually promote the specified sandbox or run_name (e.g. sandbox_xgboost).",
    )
    args = parser.parse_args()

    ranked = compare_sandboxes()

    if args.compare_only:
        print("ℹ️  Compare-only mode: Production was not modified.\n")
        return

    if args.promote:
        promote_model(args.promote, ranked)
        return

    if not sys.stdin.isatty():
        print("ℹ️  No automatic promotion performed. To promote a model manually, run:")
        for rec in ranked:
            print(f"   python3 -B src/ml/evaluate_champion.py --promote {rec['_sandbox_name']}")
        print()
        return

    try:
        choice = input(
            f"Enter [1-{len(ranked)}] to promote a model to Production, or [0 / Enter] to cancel: "
        ).strip()
    except EOFError:
        choice = ""

    if not choice or choice == "0":
        print("⏸️  Promotion cancelled. Production was not modified.\n")
        return

    if not choice.isdigit() or not (1 <= int(choice) <= len(ranked)):
        print(f"❌ Invalid choice '{choice}'. Production was not modified.\n")
        sys.exit(1)

    selected_sandbox = ranked[int(choice) - 1]["_sandbox_name"]
    promote_model(selected_sandbox, ranked)


if __name__ == "__main__":
    main()
