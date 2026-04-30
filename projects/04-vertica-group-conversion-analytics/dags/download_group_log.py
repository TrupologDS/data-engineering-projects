from __future__ import annotations

from datetime import datetime
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
import boto3

AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "https://storage.yandexcloud.net")

BUCKET = "sprint6"
KEY = "group_log.csv"
DST = os.getenv("GROUP_LOG_DST", "/data/group_log.csv")

def download():
    if not AWS_ACCESS_KEY_ID or not AWS_SECRET_ACCESS_KEY:
        raise RuntimeError("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set")
    os.makedirs(os.path.dirname(DST), exist_ok=True)
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )
    s3.download_file(Bucket=BUCKET, Key=KEY, Filename=DST)
    print("Downloaded:", DST)

with DAG(
    dag_id="download_group_log",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["staging", "s3"],
) as dag:
    PythonOperator(task_id="download_group_log", python_callable=download)
