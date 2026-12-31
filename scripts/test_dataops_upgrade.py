"""Exercise the DataOps upgrade twice against a disposable PostgreSQL 15 database."""
import subprocess
import time
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "docker/init-db/03_dataops.sql"


def main():
    name = f"aq-upgrade-{uuid4().hex[:12]}"
    subprocess.run(["docker", "run", "--rm", "-d", "--name", name, "--network", "none",
                    "--tmpfs", "/var/lib/postgresql/data", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                    "postgres:15-alpine"], check=True)
    try:
        def execute(sql):
            return subprocess.run(
                ["docker", "exec", "-i", name, "psql", "-h", "127.0.0.1", "-U", "postgres",
                 "-XAtq", "-v", "ON_ERROR_STOP=1", "--single-transaction", "-f", "-"],
                input=sql, text=True, capture_output=True, timeout=15
            )

        for _ in range(60):
            if execute("SELECT 1").returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError("Disposable database did not start")

        def check(sql, expected=""):
            result = execute(sql)
            if result.returncode or result.stdout.strip() != expected:
                raise RuntimeError(result.stderr or result.stdout or "Unexpected empty result")

        migration = SQL.read_text(encoding="utf-8")
        check("""CREATE TABLE air_quality_measurements (
            id serial PRIMARY KEY, timestamp timestamp, processed_at timestamp,
            status text, is_anomaly boolean);
            INSERT INTO air_quality_measurements (timestamp, processed_at, status, is_anomaly)
            VALUES ('2026-12-31', '2026-12-31 00:00:10', 'active', true),
                   ('2026-12-01', '2026-12-31', 'backfill', false);""")
        for _ in range(2):
            check(migration)
            check("SELECT count(*) FROM air_quality_measurements", "2")
            check("SELECT * FROM gold.aq_daily_stream", "2026-12-31|1|1|10.00|10.00")
        print("OK: repeated upgrade preserved both rows and excluded backfill from latency")
    finally:
        subprocess.run(["docker", "rm", "-f", name], check=True)


if __name__ == "__main__":
    main()
