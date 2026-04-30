from datetime import datetime
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "student",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="geo_datalake_marts",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2022, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["datalake", "geo"],
) as dag:
    scripts_dir = os.getenv("GEO_MART_SCRIPTS_DIR", "/lessons/src")

    mart_user = BashOperator(
        task_id="mart_user",
        bash_command=f"spark-submit {scripts_dir}/mart_user.py --date {{{{ ds }}}}",
    )

    mart_zone = BashOperator(
        task_id="mart_zone",
        bash_command=f"spark-submit {scripts_dir}/mart_zone.py --date {{{{ ds }}}}",
    )

    mart_friends = BashOperator(
        task_id="mart_friends",
        bash_command=f"spark-submit {scripts_dir}/mart_friends.py --date {{{{ ds }}}}",
    )

    mart_user >> mart_zone >> mart_friends
