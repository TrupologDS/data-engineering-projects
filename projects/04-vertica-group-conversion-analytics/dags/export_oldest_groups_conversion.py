from __future__ import annotations

from datetime import datetime
import csv
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
import vertica_python

conn_info = {
    'host': os.getenv('VERTICA_HOST', 'localhost'),
    'port': int(os.getenv('VERTICA_PORT', '5433')),
    'user': os.getenv('VERTICA_USER'),
    'password': os.getenv('VERTICA_PASSWORD'),
    'database': os.getenv('VERTICA_DB', 'dwh'),
    'autocommit': True,
    'use_prepared_statements': False,
}

DST = os.getenv("MARKETING_CSV", "/data/oldest_groups_conversion.csv")
SCHEMA_PREFIX = os.getenv("VERTICA_SCHEMA_PREFIX", "ANALYTICS").upper()
DWH_SCHEMA = f"{SCHEMA_PREFIX}__DWH"

SQL = f"""
SELECT
  hk_group_id,
  group_id,
  group_name,
  cnt_added_users,
  cnt_users_in_group_with_messages,
  group_conversion
FROM "{DWH_SCHEMA}".v_oldest_groups_conversion
ORDER BY group_conversion DESC
"""

def export_csv():
    if not conn_info["user"] or not conn_info["password"]:
        raise RuntimeError("VERTICA_USER and VERTICA_PASSWORD must be set")
    os.makedirs(os.path.dirname(DST), exist_ok=True)
    with vertica_python.connect(**conn_info) as conn:
        cur = conn.cursor()
        cur.execute(SQL)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    with open(DST, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)
    print("Saved CSV:", DST, "rows:", len(rows))

with DAG(
    dag_id="export_oldest_groups_conversion",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["marketing", "export", "vertica"],
) as dag:
    PythonOperator(task_id="export_csv", python_callable=export_csv)
