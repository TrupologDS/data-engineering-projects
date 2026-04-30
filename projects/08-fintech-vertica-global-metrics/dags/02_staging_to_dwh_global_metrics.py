import os
from datetime import datetime, date, timedelta

import vertica_python

from airflow import DAG
from airflow.exceptions import AirflowSkipException

try:
    from airflow.operators.python import PythonOperator
except Exception:
    from airflow.operators.python_operator import PythonOperator


def _get_target_date(context) -> date:
    ld = context.get("logical_date") or context.get("execution_date")
    if ld is not None:
        return ld.date()
    ds = context.get("ds")
    if ds:
        return datetime.strptime(ds, "%Y-%m-%d").date()
    raise RuntimeError("Cannot determine target date")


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


def load_global_metrics(**context):
    target = _get_target_date(context)
    if target < date(2022, 10, 1) or target > date(2022, 10, 31):
        raise AirflowSkipException("out of October 2022")

    usd_code = int(os.getenv("USD_CODE", "420"))
    date_str = target.isoformat()

    conn_info = _vertica_conn_info()
    prefix = conn_info["user"].upper()

    stg_schema = f"{prefix}__STAGING"
    dwh_schema = f"{prefix}__DWH"

    tbl_tx = f"{stg_schema}.transactions"
    tbl_cur = f"{stg_schema}.currencies"
    tbl_metrics = f"{dwh_schema}.global_metrics"

    with vertica_python.connect(**conn_info) as conn:
        cur = conn.cursor()

        cur.execute(
            f"""
            SELECT COUNT(*)
            FROM {tbl_cur}
            WHERE date_update = DATE '{date_str}'
              AND currency_code_with = {usd_code}
            """
        )
        rates_cnt = cur.fetchone()[0]
        if rates_cnt == 0:
            raise AirflowSkipException("no rates for USD_CODE on date")

        cur.execute(f"DELETE FROM {tbl_metrics} WHERE date_update = DATE '{date_str}'")

        cur.execute(
            f"""
            INSERT INTO {tbl_metrics} (
                date_update,
                currency_from,
                amount_total,
                cnt_transactions,
                avg_transactions_per_account,
                cnt_accounts_make_transactions
            )
            WITH cur_list AS (
                SELECT DISTINCT currency_code AS currency_from
                FROM {tbl_cur}
                WHERE date_update = DATE '{date_str}'
                  AND currency_code_with = {usd_code}
            ),
            tx_agg AS (
                SELECT
                    t.currency_code AS currency_from,
                    ROUND(SUM((t.amount::NUMERIC(18,6) / 100.0) / c.currency_with_div), 2) AS amount_total,
                    COUNT(*) AS cnt_transactions,
                    COUNT(DISTINCT t.account_number_from) AS cnt_accounts_make_transactions,
                    ROUND(
                        COUNT(*)::NUMERIC(18,6) / NULLIF(COUNT(DISTINCT t.account_number_from), 0),
                        6
                    ) AS avg_transactions_per_account
                FROM {tbl_tx} t
                JOIN {tbl_cur} c
                  ON c.date_update = DATE(t.transaction_dt)
                 AND c.currency_code = t.currency_code
                 AND c.currency_code_with = {usd_code}
                WHERE DATE(t.transaction_dt) = DATE '{date_str}'
                  AND t.account_number_from >= 0
                  AND t.account_number_to >= 0
                  AND t.status = 'done'
                GROUP BY 1
            )
            SELECT
                DATE '{date_str}' AS date_update,
                cl.currency_from,
                COALESCE(ta.amount_total, 0) AS amount_total,
                COALESCE(ta.cnt_transactions, 0) AS cnt_transactions,
                COALESCE(ta.avg_transactions_per_account, 0) AS avg_transactions_per_account,
                COALESCE(ta.cnt_accounts_make_transactions, 0) AS cnt_accounts_make_transactions
            FROM cur_list cl
            LEFT JOIN tx_agg ta
              ON ta.currency_from = cl.currency_from
            """
        )

        cur.execute(
            f"SELECT COUNT(*) FROM {tbl_metrics} WHERE date_update = DATE '{date_str}'"
        )
        out_cnt = cur.fetchone()[0]

    print(
        f"[global_metrics] date={date_str} rows_inserted={out_cnt} USD_CODE={usd_code}"
    )


default_args = {"owner": "student", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="staging_to_dwh_global_metrics",
    default_args=default_args,
    start_date=datetime(2022, 10, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["final-project"],
) as dag:
    PythonOperator(task_id="load_global_metrics", python_callable=load_global_metrics)
