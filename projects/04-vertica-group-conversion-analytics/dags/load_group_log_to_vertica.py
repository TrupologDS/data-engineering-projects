from __future__ import annotations

from datetime import datetime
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

SCHEMA_PREFIX = os.getenv("VERTICA_SCHEMA_PREFIX", "ANALYTICS").upper()
SCHEMA = f"{SCHEMA_PREFIX}__STAGING"
DATA_FILE = os.getenv("GROUP_LOG_DST", "/data/group_log.csv")

def _exec(sql: str) -> None:
    if not conn_info["user"] or not conn_info["password"]:
        raise RuntimeError("VERTICA_USER and VERTICA_PASSWORD must be set")
    with vertica_python.connect(**conn_info) as conn:
        conn.cursor().execute(sql)

def copy_group_log():
    _exec(f'TRUNCATE TABLE "{SCHEMA}".group_log;')

    src = DATA_FILE.replace("\\", "\\\\")
    copy_sql = f"""
COPY "{SCHEMA}".group_log
(
    group_id,
    user_id,
    user_id_from,
    event,
    dt FILLER TIMESTAMP,
    "datetime" AS dt
)
FROM LOCAL '{src}'
DELIMITER ',' SKIP 1 ENCLOSED BY '"'
NULL '' DIRECT
"""
    with vertica_python.connect(**conn_info) as conn:
        conn.cursor().execute(copy_sql)

with DAG(
    dag_id="load_group_log_to_vertica",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["project", "staging", "vertica"],
) as dag:
    PythonOperator(task_id="copy_group_log", python_callable=copy_group_log)
