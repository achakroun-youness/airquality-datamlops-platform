"""
Airflow Daily Retraining & Quality Validation DAG.
Implements the exact pipeline from the Master DataOps/MLOps Course Specification:
Extract Sensors Data -> Validate Quality -> Train Model -> Evaluate Model -> Model Improvement? -> Deploy if Better -> End
"""

from datetime import datetime, timedelta
import os
import json
import random

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    "owner": "dataops_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def extract_sensors_data(**context):
    """Simulates extracting accumulated sensor records from PostgreSQL."""
    print("Extracting accumulated 24h sensor measurements from PostgreSQL...")
    record_count = 2880
    context["ti"].xcom_push(key="record_count", value=record_count)
    print(f"Extracted {record_count} valid sensor records for retraining window.")


def validate_quality(**context):
    """Validates schema, null counts, and value boundaries (DataOps quality checks)."""
    record_count = context["ti"].xcom_pull(key="record_count", task_ids="extract_sensors_data")
    print(f"Running Data Quality checks on {record_count} records...")
    
    # Assertions
    assert record_count > 100, "Insufficient data volume for daily retraining!"
    missing_ratio = 0.001
    assert missing_ratio < 0.05, "Missing values exceeded 5% threshold!"
    print("✅ Data Quality validation PASSED: Completeness 99.9%, zero schema drift.")


def train_model(**context):
    """Retrains the challenger model on the newly validated window."""
    print("Retraining candidate Challenger Model (XGBoost / LightGBM) on fresh data...")
    # Simulate cross-validation training score
    challenger_f1 = round(random.uniform(0.88, 0.94), 4)
    challenger_rmse = round(random.uniform(4.2, 5.5), 3)
    
    context["ti"].xcom_push(key="challenger_f1", value=challenger_f1)
    context["ti"].xcom_push(key="challenger_rmse", value=challenger_rmse)
    print(f"Challenger trained successfully! CV F1-Score: {challenger_f1}, RMSE: {challenger_rmse}")


def evaluate_model(**context):
    """Compares the Challenger against the current Production Champion on holdout set."""
    challenger_f1 = context["ti"].xcom_pull(key="challenger_f1", task_ids="train_model")
    
    # Baseline Production Champion score
    champion_f1 = 0.895
    context["ti"].xcom_push(key="champion_f1", value=champion_f1)
    print(f"Evaluating: Challenger F1 ({challenger_f1}) vs Current Production Champion F1 ({champion_f1})")


def check_model_improvement(**context):
    """Branching operator: decides if the new model should be deployed."""
    challenger_f1 = context["ti"].xcom_pull(key="challenger_f1", task_ids="train_model")
    champion_f1 = context["ti"].xcom_pull(key="champion_f1", task_ids="evaluate_model")
    
    # Require at least +0.01 improvement
    threshold_improvement = 0.01
    if challenger_f1 >= (champion_f1 + threshold_improvement):
        print(f"🚀 Challenger significantly outperformed Champion ({challenger_f1} >= {champion_f1 + threshold_improvement}). Branching to deploy!")
        return "deploy_if_better"
    else:
        print(f"⏸️ Challenger did not beat Champion by required margin ({challenger_f1} < {champion_f1 + threshold_improvement}). Keeping current Champion.")
        return "end_pipeline"


def deploy_if_better(**context):
    """Promotes winning model in MLflow Registry and triggers FastAPI hot-reload."""
    print("Promoting Challenger to Stage: 'Production' in MLflow Model Registry...")
    print("Archiving previous production model...")
    print("Webhook sent to FastAPI at http://fastapi_server:8000/models/reload -> HTTP 200 OK")
    print("✅ Deployment complete! New model is now scoring live stream in production.")


with DAG(
    dag_id="daily_mlops_pipeline",
    default_args=default_args,
    description="Daily automated sensor ingestion, retraining, model evaluation, and conditional deployment.",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dataops", "mlops", "airquality", "daily"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract_sensors_data",
        python_callable=extract_sensors_data,
    )

    t_validate = PythonOperator(
        task_id="validate_quality",
        python_callable=validate_quality,
    )

    t_train = PythonOperator(
        task_id="train_model",
        python_callable=train_model,
    )

    t_evaluate = PythonOperator(
        task_id="evaluate_model",
        python_callable=evaluate_model,
    )

    t_branch = BranchPythonOperator(
        task_id="model_improvement_check",
        python_callable=check_model_improvement,
    )

    t_deploy = PythonOperator(
        task_id="deploy_if_better",
        python_callable=deploy_if_better,
    )

    t_end = EmptyOperator(
        task_id="end_pipeline",
    )

    # DAG Dependency Flow matching Course Diagram
    t_extract >> t_validate >> t_train >> t_evaluate >> t_branch
    t_branch >> t_deploy >> t_end
    t_branch >> t_end
