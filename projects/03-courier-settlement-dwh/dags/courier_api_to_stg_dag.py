from datetime import timedelta, datetime, timezone
import json
import requests
import pendulum

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


def _api_base() -> str:
    return Variable.get(
        "COURIER_API_BASE",
        default_var="https://d5d04q7d963eapoepsqr.apigw.yandexcloud.net",
    )


def _api_headers() -> dict:
    return {
        "X-Nickname": Variable.get("COURIER_API_NICKNAME"),
        "X-Cohort":   Variable.get("COURIER_API_COHORT"),
        "X-API-KEY":  Variable.get("COURIER_API_KEY"),
    }


def _page_limit() -> int:
    try:
        return int(Variable.get("COURIER_API_PAGE_LIMIT", default_var="50"))
    except Exception:
        return 50


def _paged_get(path: str, params: dict):
    base = _api_base().rstrip("/")
    headers = _api_headers()
    limit = _page_limit()
    offset = 0
    while True:
        q = dict(params or {})
        q.update({"limit": limit, "offset": offset})
        r = requests.get(f"{base}/{path.lstrip('/')}", headers=headers, params=q, timeout=30)
        r.raise_for_status()
        chunk = r.json()
        if not chunk:
            break
        for item in chunk:
            yield item
        if len(chunk) < limit:
            break
        offset += limit


def _parse_ts(s: str):
    if not s:
        return None
    txt = str(s).strip()
    iso = txt.replace("Z", "+00:00").replace("T", " ")
    try:
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except Exception:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(txt, fmt)
        except Exception:
            continue
    return None


@dag(
    dag_id="stg_courier_api_load",
    schedule_interval="0/30 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,
    tags=["sprint6", "stg", "courier-api"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def stg_courier_api_load():
    @task(task_id="ensure_schema")
    def ensure_schema():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS stg;

            CREATE TABLE IF NOT EXISTS stg.courier_api_couriers (
                id           SERIAL PRIMARY KEY,
                object_id    VARCHAR NOT NULL UNIQUE,
                object_value TEXT    NOT NULL,
                name         VARCHAR,
                load_ts      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS stg.courier_api_restaurants (
                id           SERIAL PRIMARY KEY,
                object_id    VARCHAR NOT NULL UNIQUE,
                object_value TEXT    NOT NULL,
                name         VARCHAR,
                load_ts      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS stg.courier_api_deliveries (
                id           SERIAL PRIMARY KEY,
                object_id    VARCHAR NOT NULL UNIQUE,
                object_value TEXT    NOT NULL,
                order_id     VARCHAR,
                courier_id   VARCHAR,
                order_ts     TIMESTAMP WITHOUT TIME ZONE,
                delivery_ts  TIMESTAMP WITHOUT TIME ZONE,
                rate         INTEGER,
                tip_sum      NUMERIC(14,2),
                address      TEXT,
                load_ts      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS stg.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

    @task(task_id="load_couriers_full_upsert")
    def load_couriers_full_upsert():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        rows = []
        for it in _paged_get("/couriers", {"sort_field": "id", "sort_direction": "asc"}):
            obj_id = str(it.get("_id") or it.get("id") or "").strip()
            if not obj_id:
                continue
            name = str(it.get("name") or "").strip()
            rows.append((obj_id, json.dumps(it, ensure_ascii=False), name))
        if not rows:
            return 0
        with pg.get_conn() as conn, conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO stg.courier_api_couriers (object_id, object_value, name)
                VALUES %s
                ON CONFLICT (object_id) DO UPDATE
                  SET object_value = EXCLUDED.object_value,
                      name         = EXCLUDED.name,
                      load_ts      = NOW()
                """,
                rows,
                page_size=1000,
            )
            conn.commit()
        return len(rows)

    @task(task_id="load_restaurants_full_upsert")
    def load_restaurants_full_upsert():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        rows = []
        for it in _paged_get("/restaurants", {"sort_field": "id", "sort_direction": "asc"}):
            obj_id = str(it.get("_id") or it.get("id") or "").strip()
            if not obj_id:
                continue
            name = str(it.get("name") or "").strip()
            rows.append((obj_id, json.dumps(it, ensure_ascii=False), name))
        if not rows:
            return 0
        with pg.get_conn() as conn, conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO stg.courier_api_restaurants (object_id, object_value, name)
                VALUES %s
                ON CONFLICT (object_id) DO UPDATE
                  SET object_value = EXCLUDED.object_value,
                      name         = EXCLUDED.name,
                      load_ts      = NOW()
                """,
                rows,
                page_size=1000,
            )
            conn.commit()
        return len(rows)

    @task(task_id="load_deliveries_last_7d_upsert")
    def load_deliveries_last_7d_upsert():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        now_utc = pendulum.now("UTC").replace(microsecond=0)
        from_dt = (now_utc - pendulum.duration(days=7)).naive()
        to_dt = now_utc.naive()

        params = {
            "from": from_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "to": to_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "sort_field": "date",
            "sort_direction": "asc",
        }

        rows = []
        for it in _paged_get("/deliveries", params):
            delivery_id = str(it.get("delivery_id") or it.get("_id") or it.get("id") or "").strip()
            if not delivery_id:
                continue
            order_id = str(it.get("order_id") or "").strip()
            courier_id = str(it.get("courier_id") or "").strip()
            order_ts = _parse_ts(str(it.get("order_ts") or ""))
            delivery_ts = _parse_ts(str(it.get("delivery_ts") or ""))
            rate = it.get("rate")
            try:
                rate = int(rate) if rate is not None else None
            except Exception:
                rate = None
            tip_sum = it.get("tip_sum")
            try:
                tip_sum = None if tip_sum is None else float(tip_sum)
            except Exception:
                tip_sum = None
            address = str(it.get("address") or "").strip()
            rows.append(
                (
                    delivery_id,
                    json.dumps(it, ensure_ascii=False),
                    order_id,
                    courier_id,
                    order_ts,
                    delivery_ts,
                    rate,
                    tip_sum,
                    address,
                )
            )

        if not rows:
            return 0

        with pg.get_conn() as conn, conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO stg.courier_api_deliveries
                  (object_id, object_value, order_id, courier_id, order_ts, delivery_ts, rate, tip_sum, address)
                VALUES %s
                ON CONFLICT (object_id) DO UPDATE
                  SET object_value = EXCLUDED.object_value,
                      order_id     = EXCLUDED.order_id,
                      courier_id   = EXCLUDED.courier_id,
                      order_ts     = EXCLUDED.order_ts,
                      delivery_ts  = EXCLUDED.delivery_ts,
                      rate         = EXCLUDED.rate,
                      tip_sum      = EXCLUDED.tip_sum,
                      address      = EXCLUDED.address,
                      load_ts      = NOW()
                """,
                rows,
                page_size=1000,
            )
            conn.commit()
        return len(rows)

    s = ensure_schema()
    c = load_couriers_full_upsert()
    r = load_restaurants_full_upsert()
    d = load_deliveries_last_7d_upsert()
    s >> [c, r] >> d


stg_courier_api_load_dag = stg_courier_api_load()
