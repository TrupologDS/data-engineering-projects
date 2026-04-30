import time
import os
import requests
import json
import pandas as pd
from pathlib import Path

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.hooks.http_hook import HttpHook

DAGS_DIR = Path(__file__).resolve().parent
PROJECT_DIR = DAGS_DIR.parent
SQL_DIR = PROJECT_DIR / "sql"
MIGRATIONS_DIR = PROJECT_DIR / "migrations"

http_conn_id = HttpHook.get_connection("http_conn_id")
api_key = http_conn_id.extra_dejson.get("api_key")
base_url = http_conn_id.host

postgres_conn_id = "postgresql_de"

nickname = os.getenv("SALES_API_NICKNAME", "your_nickname")
cohort = os.getenv("SALES_API_COHORT", "your_cohort")

headers = {
    "X-Nickname": nickname,
    "X-Cohort": cohort,
    "X-Project": "True",
    "X-API-KEY": api_key,
    "Content-Type": "application/x-www-form-urlencoded",
}


def generate_report(ti):
    response = requests.post(f"{base_url}/generate_report", headers=headers)
    response.raise_for_status()
    task_id = json.loads(response.content)["task_id"]
    ti.xcom_push(key="task_id", value=task_id)


def get_report(ti):
    task_id = ti.xcom_pull(key="task_id")
    report_id = None
    for _ in range(20):
        response = requests.get(
            f"{base_url}/get_report?task_id={task_id}", headers=headers
        )
        response.raise_for_status()
        status = json.loads(response.content)["status"]
        if status == "SUCCESS":
            report_id = json.loads(response.content)["data"]["report_id"]
            break
        time.sleep(10)
    if not report_id:
        raise TimeoutError("Report generation timed out")
    ti.xcom_push(key="report_id", value=report_id)


def get_increment(date, ti):
    report_id = ti.xcom_pull(key="report_id")
    response = requests.get(
        f"{base_url}/get_increment?report_id={report_id}&date={str(date)}T00:00:00",
        headers=headers,
    )
    response.raise_for_status()
    increment_id = json.loads(response.content)["data"]["increment_id"]
    if not increment_id:
        raise ValueError("Increment is empty. Most probably due to error in API call.")
    ti.xcom_push(key="increment_id", value=increment_id)


def upload_data_to_staging(filename, date, pg_table, pg_schema, ti):
    increment_id = ti.xcom_pull(key="increment_id")
    s3_filename = f"https://storage.yandexcloud.net/s3-sprint3/cohort_{cohort}/{nickname}/project/{increment_id}/{filename}"
    local_filename = date.replace("-", "") + "_" + filename
    response = requests.get(s3_filename)
    response.raise_for_status()
    open(local_filename, "wb").write(response.content)

    df = pd.read_csv(local_filename)
    if "id" in df.columns:
        df = df.drop("id", axis=1)
    df.columns = [c.strip() for c in df.columns]
    if "status" not in df.columns:
        df["status"] = "shipped"
    df["status"] = df["status"].fillna("shipped").str.lower()
    if "uniq_id" in df.columns:
        df = df.drop_duplicates(subset=["uniq_id"])

    postgres_hook = PostgresHook(postgres_conn_id)
    engine = postgres_hook.get_sqlalchemy_engine()
    row_count = df.to_sql(
        pg_table, engine, schema=pg_schema, if_exists="append", index=False
    )
    print(f"{row_count} rows were inserted")


args = {
    "owner": "student",
    "email": [],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
}

business_dt = "{{ ds }}"

with DAG(
    "sales_mart",
    default_args=args,
    description="Provide default dag for sprint3 - updated with statuses and retention",
    catchup=True,
    start_date=datetime.today() - timedelta(days=7),
    end_date=datetime.today() - timedelta(days=1),
    template_searchpath=[str(SQL_DIR), str(MIGRATIONS_DIR)],
) as dag:
    generate_report = PythonOperator(
        task_id="generate_report", python_callable=generate_report
    )

    get_report = PythonOperator(task_id="get_report", python_callable=get_report)

    get_increment = PythonOperator(
        task_id="get_increment",
        python_callable=get_increment,
        op_kwargs={"date": business_dt},
    )

    migrate_staging_user_order_log = PostgresOperator(
        task_id="migrate_staging_user_order_log",
        postgres_conn_id=postgres_conn_id,
        sql="001_staging_user_order_log_add_status.sql",
    )

    cleanup_staging_day = PostgresOperator(
        task_id="cleanup_staging_day",
        postgres_conn_id=postgres_conn_id,
        sql="DELETE FROM staging.user_order_log WHERE date_time::date = '{{ ds }}'::date;",
    )

    upload_user_order_inc = PythonOperator(
        task_id="upload_user_order_inc",
        python_callable=upload_data_to_staging,
        op_kwargs={
            "date": business_dt,
            "filename": "user_order_log_inc.csv",
            "pg_table": "user_order_log",
            "pg_schema": "staging",
        },
    )

    update_d_item_table = PostgresOperator(
        task_id="update_d_item",
        postgres_conn_id=postgres_conn_id,
        sql="03_mart_d_item.sql",
    )

    update_d_customer_table = PostgresOperator(
        task_id="update_d_customer",
        postgres_conn_id=postgres_conn_id,
        sql="02_mart_d_customer.sql",
    )

    update_d_city_table = PostgresOperator(
        task_id="update_d_city",
        postgres_conn_id=postgres_conn_id,
        sql="01_mart_d_city.sql",
    )

    migrate_f_sales_table = PostgresOperator(
        task_id="migrate_f_sales_table",
        postgres_conn_id=postgres_conn_id,
        sql="002_mart_f_sales_add_status.sql",
    )

    update_f_sales = PostgresOperator(
        task_id="update_f_sales",
        postgres_conn_id=postgres_conn_id,
        sql="04_mart_f_sales.sql",
    )

    create_f_customer_retention = PostgresOperator(
        task_id="create_f_customer_retention",
        postgres_conn_id=postgres_conn_id,
        sql="003_mart_f_customer_retention_create.sql",
    )

    update_f_customer_retention = PostgresOperator(
        task_id="update_f_customer_retention",
        postgres_conn_id=postgres_conn_id,
        sql="05_mart_f_customer_retention_upsert.sql",
    )

    (
        generate_report
        >> get_report
        >> get_increment
        >> migrate_staging_user_order_log
        >> cleanup_staging_day
        >> upload_user_order_inc
        >> [update_d_item_table, update_d_city_table, update_d_customer_table]
        >> migrate_f_sales_table
        >> update_f_sales
        >> create_f_customer_retention
        >> update_f_customer_retention
    )
