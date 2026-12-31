"""Read the running Compose stack after a live ETL run. No resets or DAG triggers."""
import json
import subprocess
import sys
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "--env-file", ".env", "-f", "docker/docker-compose.yml",
           "-f", "docker/docker-compose.airflow.yml"]


def query(service, sql):
    command = ["psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", sql]
    if service == "airflow_db":
        command[1:1] = ["-U", "airflow", "-d", "airflow"]
    else:
        command = ["sh", "-c", 'exec psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"',
                   "psql", *command[1:]]
    return subprocess.check_output(COMPOSE + ["exec", "-T", service, *command],
                                   cwd=ROOT, text=True, timeout=40).strip()


def main():
    subprocess.run(COMPOSE + ["config", "-q"], cwd=ROOT, check=True)
    for url in ["http://localhost:5000/health", "http://localhost:3000/api/health",
                "http://localhost:8080/health"]:
        with urlopen(url, timeout=10) as response:
            if ":8080/" in url:
                health = json.load(response)
                for component in ["metadatabase", "scheduler"]:
                    if health[component]["status"] != "healthy":
                        raise RuntimeError(f"Unhealthy Airflow {component}")
            print("OK", url)
    subprocess.run([sys.executable, "scripts/test_pipeline_e2e.py"], cwd=ROOT, check=True)
    for view in ["aq_task_metrics", "aq_run_metrics", "aq_daily_runs", "gold.aq_daily_stream"]:
        stream = view.startswith("gold.")
        condition = "" if stream else " WHERE dag_id = 'eayy_etl_spark_pg'"
        rows = query("postgres" if stream else "airflow_db", f"SELECT count(*) FROM {view}{condition}")
        if not int(rows):
            raise RuntimeError(f"{view} is empty. Check the live ETL and rerun after successful ingestion.")
        print(view, rows)


if __name__ == "__main__":
    main()
