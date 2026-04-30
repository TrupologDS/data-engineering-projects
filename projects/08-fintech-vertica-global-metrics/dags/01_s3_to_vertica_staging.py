import io
import os
from datetime import datetime, date, timedelta

import boto3
import pandas as pd
import vertica_python

from airflow import DAG
from airflow.exceptions import AirflowSkipException

try:
    from airflow.operators.python import PythonOperator
except Exception:
    from airflow.operators.python_operator import PythonOperator


S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "https://storage.yandexcloud.net")
S3_BUCKET = os.getenv("S3_BUCKET", "final-project")
S3_KEY_CURRENCIES = os.getenv("S3_KEY_CURRENCIES", "currencies_history.csv")
S3_TRANSACTIONS_BATCHES = int(os.getenv("S3_TRANSACTIONS_BATCHES", "10"))
S3_KEYS_TRANSACTIONS = [
    f"transactions_batch_{i}.csv" for i in range(1, S3_TRANSACTIONS_BATCHES + 1)
]

CURRENCY_COLS = [
    "date_update",
    "currency_code",
    "currency_code_with",
    "currency_with_div",
]
TRANSACTION_COLS = [
    "operation_id",
    "account_number_from",
    "account_number_to",
    "currency_code",
    "country",
    "status",
    "transaction_type",
    "amount",
    "transaction_dt",
]


def _get_target_date(context) -> date:
    ld = context.get("logical_date") or context.get("execution_date")
    if ld is not None:
        return ld.date()
    ds = context.get("ds")
    if ds:
        return datetime.strptime(ds, "%Y-%m-%d").date()
    raise RuntimeError("Cannot determine target date")


def _s3_client():
    key_id = os.getenv("S3_ACCESS_KEY_ID")
    secret = os.getenv("S3_SECRET_ACCESS_KEY")
    if not key_id or not secret:
        raise RuntimeError("S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY are not set")
    session = boto3.session.Session(
        aws_access_key_id=key_id, aws_secret_access_key=secret
    )
    return session.client("s3", endpoint_url=S3_ENDPOINT_URL)


def _vertica_conn_info():
    host = os.getenv("VERTICA_HOST", "localhost")
    port = int(os.getenv("VERTICA_PORT", "5433"))
    user = os.getenv("VERTICA_USER")
    password = os.getenv("VERTICA_PASSWORD")
    database = os.getenv("VERTICA_DB", "dwh")
    tlsmode = os.getenv("VERTICA_TLSMODE", "disable")
    if not user or not password:
        raise RuntimeError("VERTICA_USER / VERTICA_PASSWORD are not set")
    return {
        "host": host,
        "port": port,
        "user": user,
        "password": password,
        "database": database,
        "autocommit": True,
        "tlsmode": tlsmode,
    }


def _schema_prefix(conn_info: dict) -> str:
    return conn_info["user"].upper()


def _copy_df_to_vertica(
    cur, table_fullname: str, columns: list, df: pd.DataFrame
) -> int:
    if df.empty:
        return 0
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=True, na_rep="")
    data = io.BytesIO(buf.getvalue().encode("utf-8"))
    cols_sql = ", ".join(columns)
    copy_sql = f"COPY {table_fullname} ({cols_sql}) FROM STDIN DELIMITER ',' ENCLOSED BY '\"' SKIP 1 ABORT ON ERROR"
    cur.copy(copy_sql, data, buffer_size=65536)
    return len(df)


def load_currencies(**context):
    target = _get_target_date(context)
    if target < date(2022, 10, 1) or target > date(2022, 10, 31):
        raise AirflowSkipException("out of October 2022")

    date_str = target.isoformat()
    s3 = _s3_client()
    obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY_CURRENCIES)
    df = pd.read_csv(io.BytesIO(obj["Body"].read()))
    df_day = df[df["date_update"].astype(str) == date_str].copy()
    if df_day.empty:
        raise AirflowSkipException("no currencies for date")

    df_day = df_day[CURRENCY_COLS]
    conn_info = _vertica_conn_info()
    prefix = _schema_prefix(conn_info)
    table = f"{prefix}__STAGING.currencies"

    with vertica_python.connect(**conn_info) as conn:
        cur = conn.cursor()
        cur.execute(f"DELETE FROM {table} WHERE date_update = DATE '{date_str}'")
        inserted = _copy_df_to_vertica(cur, table, CURRENCY_COLS, df_day)
        cur.execute(
            f"SELECT COUNT(*) FROM {table} WHERE date_update = DATE '{date_str}'"
        )
        cnt = cur.fetchone()[0]

    print(
        f"[currencies] date={date_str} inserted={inserted} total_in_table_for_date={cnt}"
    )


def load_transactions(**context):
    target = _get_target_date(context)
    if target < date(2022, 10, 1) or target > date(2022, 10, 31):
        raise AirflowSkipException("out of October 2022")

    date_str = target.isoformat()
    s3 = _s3_client()
    conn_info = _vertica_conn_info()
    prefix = _schema_prefix(conn_info)
    table = f"{prefix}__STAGING.transactions"

    total_inserted = 0

    with vertica_python.connect(**conn_info) as conn:
        cur = conn.cursor()
        cur.execute(
            f"DELETE FROM {table} WHERE DATE(transaction_dt) = DATE '{date_str}'"
        )

        for key in S3_KEYS_TRANSACTIONS:
            obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
            for chunk in pd.read_csv(obj["Body"], chunksize=200_000, dtype=str):
                if "transaction_dt" not in chunk.columns:
                    continue
                chunk = chunk.dropna(subset=["transaction_dt"])
                mask = chunk["transaction_dt"].astype(str).str.startswith(date_str)
                if not mask.any():
                    continue
                day_part = chunk.loc[mask, TRANSACTION_COLS].copy()
                total_inserted += _copy_df_to_vertica(
                    cur, table, TRANSACTION_COLS, day_part
                )

        cur.execute(
            f"SELECT COUNT(*) FROM {table} WHERE DATE(transaction_dt) = DATE '{date_str}'"
        )
        cnt = cur.fetchone()[0]

    print(
        f"[transactions] date={date_str} inserted={total_inserted} total_in_table_for_date={cnt}"
    )


default_args = {"owner": "student", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="s3_to_vertica_staging",
    default_args=default_args,
    start_date=datetime(2022, 10, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["final-project"],
) as dag:
    t1 = PythonOperator(task_id="load_currencies", python_callable=load_currencies)
    t2 = PythonOperator(task_id="load_transactions", python_callable=load_transactions)
    t1 >> t2
