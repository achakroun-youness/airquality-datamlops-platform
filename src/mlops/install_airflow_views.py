"""Install dashboard views after Airflow creates its metadata tables."""
import os
from pathlib import Path

from sqlalchemy import create_engine


if __name__ == "__main__":
    engine = create_engine(os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"])
    sql = Path(__file__).with_name("dataops_airflow.sql").read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.exec_driver_sql(sql)
