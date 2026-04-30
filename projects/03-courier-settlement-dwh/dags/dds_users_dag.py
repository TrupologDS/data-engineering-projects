from datetime import timedelta, datetime, timezone
from typing import Optional, Any
import json
import pendulum
from decimal import Decimal, InvalidOperation

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values
from typing import Optional, Any, Dict, Tuple, List


try:
    from lib.dict_util import str2json
except Exception:

    def str2json(s: str):
        return json.loads(s)


DAG_ID = "sprint5_example_dds_users"

WF_KEY_USERS = "dds_dm_users_workflow"
WF_KEY_RESTAURANTS = "dds_dm_restaurants_workflow"
WF_KEY_PRODUCTS = "dds_dm_products_workflow"
WF_KEY_TIMESTAMPS = "dds_dm_timestamps_workflow"
WF_KEY_ORDERS = "dds_dm_orders_workflow"
WF_KEY_FCT_SALES = "dds_fct_product_sales_workflow"


BATCH_SIZE = 1000
FAR_FUTURE_TS = datetime(2099, 12, 31, 0, 0, 0)


def _dt_no_micro(dt: datetime) -> datetime:
    return dt.replace(microsecond=0)


def _price_to_dec2(v: Any) -> Decimal:
    if v is None:
        return Decimal("0.00")
    try:
        txt = str(v).replace(",", ".").strip()
        d = Decimal(txt)
    except (InvalidOperation, ValueError):
        return Decimal("0.00")
    return d.quantize(Decimal("0.01"))


def _extract_any_id(val: Any) -> str:
    """
      - 'abc123'
      - {'$oid': 'abc123'}
      - {'_id': {'$oid': 'abc123'}}
    """
    if val is None:
        return ""
    if isinstance(val, dict):
        if "$oid" in val and val["$oid"] is not None:
            return str(val["$oid"]).strip()
        if "id" in val and val["id"] is not None:
            return _extract_any_id(val["id"])
        if "_id" in val and val["_id"] is not None:
            return _extract_any_id(val["_id"])
        return ""
    return str(val).strip()


def _parse_mongo_datetime(val: Any) -> Optional[datetime]:
    """
      - {"$date": "2025-10-26T23:56:03.480Z"}
      - {"$date": {"$numberLong": "1698354963480"}}
      - "2025-10-26T23:56:03Z" / "2025-10-26 23:56:03"
      - "2025-10-26"  (=> 00:00:00)
      - 1698354963480 (ms) / 1698354963 (sec)
    """
    if val is None:
        return None

    if isinstance(val, dict) and "$date" in val:
        inner = val["$date"]
        if isinstance(inner, str):
            txt = inner.strip().replace("Z", "+00:00")
            if len(txt) == 10 and txt[4] == "-" and txt[7] == "-":
                try:
                    d = datetime.strptime(txt, "%Y-%m-%d").date()
                    return datetime(d.year, d.month, d.day)
                except Exception:
                    return None
            try:
                dt = datetime.fromisoformat(txt)
                if dt.tzinfo:
                    dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
                return _dt_no_micro(dt)
            except Exception:
                return None
        if isinstance(inner, dict) and "$numberLong" in inner:
            try:
                ms = int(inner["$numberLong"])
                return _dt_no_micro(datetime.utcfromtimestamp(ms / 1000.0))
            except Exception:
                return None
        if isinstance(inner, (int, float)):
            sec = inner / 1000.0 if inner > 10**12 else inner
            try:
                return _dt_no_micro(datetime.utcfromtimestamp(sec))
            except Exception:
                return None

    if isinstance(val, str):
        txt = val.strip().replace("Z", "+00:00")
        if len(txt) == 10 and txt[4] == "-" and txt[7] == "-":
            try:
                d = datetime.strptime(txt, "%Y-%m-%d").date()
                return datetime(d.year, d.month, d.day)
            except Exception:
                pass
        try:
            dt = datetime.fromisoformat(txt)
            if dt.tzinfo:
                dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
            return _dt_no_micro(dt)
        except Exception:
            pass
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                return _dt_no_micro(datetime.strptime(txt, fmt))
            except Exception:
                pass
        return None

    if isinstance(val, (int, float)):
        sec = val / 1000.0 if val > 10**12 else val
        try:
            return _dt_no_micro(datetime.utcfromtimestamp(sec))
        except Exception:
            return None

    return None


def _extract_final_ts(order_doc: dict) -> Optional[datetime]:
    """
    """
    final_statuses = {"CLOSED", "CANCELLED"}

    if "date" in order_doc:
        dt = _parse_mongo_datetime(order_doc["date"])
        if dt:
            return _dt_no_micro(dt)

    def _pick_dt(obj: dict) -> Optional[datetime]:
        for k in ("date", "datetime", "timestamp", "ts", "time"):
            if k in obj:
                dt = _parse_mongo_datetime(obj[k])
                if dt:
                    return dt
        return None

    for key in (
        "order_status",
        "order_statuses",
        "status_history",
        "statuses",
        "events",
    ):
        arr = order_doc.get(key)
        if isinstance(arr, list):
            best = None
            for item in arr:
                if not isinstance(item, dict):
                    continue
                st = str(item.get("status") or item.get("state") or "").upper()
                if st in final_statuses:
                    dt = _pick_dt(item)
                    if dt and (best is None or dt > best):
                        best = dt
            if best:
                return _dt_no_micro(best)

    fs = order_doc.get("final_status")
    if isinstance(fs, dict):
        st = str(fs.get("status") or fs.get("state") or "").upper()
        if st in final_statuses:
            dt = _pick_dt(fs)
            if dt:
                return _dt_no_micro(dt)

    st_top = str(order_doc.get("status") or order_doc.get("state") or "").upper()
    if st_top in final_statuses:
        for k in ("final_status_date", "closed_at", "cancelled_at", "date", "datetime"):
            dt = _parse_mongo_datetime(order_doc.get(k))
            if dt:
                return _dt_no_micro(dt)

    return None


def _extract_order_status(order_doc: dict) -> str:
    final_statuses = {"CLOSED", "CANCELLED"}
    for key in (
        "order_statuses",
        "status_history",
        "statuses",
        "events",
        "order_status",
    ):
        arr = order_doc.get(key)
        if isinstance(arr, list):
            chosen = None
            for item in arr:
                if not isinstance(item, dict):
                    continue
                st = str(item.get("status") or item.get("state") or "").strip().upper()
                if st:
                    chosen = st if chosen is None else chosen
                if st in final_statuses:
                    chosen = st
            if chosen:
                return chosen
    fs = order_doc.get("final_status")
    if isinstance(fs, dict):
        st = str(fs.get("status") or fs.get("state") or "").strip().upper()
        if st:
            return st
    st_top = (
        str(order_doc.get("status") or order_doc.get("state") or "").strip().upper()
    )
    if st_top:
        return st_top
    return "UNKNOWN"


@dag(
    dag_id=DAG_ID,
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "dds"],
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def sprint5_example_dds_users():
    @task(task_id="dds_dm_users_load_incremental")
    def dds_dm_users_load_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS dds;

            CREATE TABLE IF NOT EXISTS dds.dm_users (
                id          SERIAL  PRIMARY KEY,
                user_id     VARCHAR NOT NULL,
                user_name   VARCHAR NOT NULL,
                user_login  VARCHAR NOT NULL
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = 'dds' AND indexname = 'dm_users_user_id_uindex'
              ) THEN
                CREATE UNIQUE INDEX dm_users_user_id_uindex ON dds.dm_users(user_id);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        last_loaded_oid = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_USERS,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(
                        payload.get("last_loaded_ts", "1970-01-01T00:00:00+00:00")
                    ).replace("Z", "+00:00")
                    dt = datetime.fromisoformat(raw_ts)
                    last_loaded_ts = (
                        dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                    )
                    last_loaded_oid = (
                        str(payload.get("last_loaded_object_id", "")) or ""
                    )
                except Exception:
                    pass

        processed_total, cur_ts, cur_oid = 0, last_loaded_ts, last_loaded_oid
        while True:
            rows = pg.get_records(
                """
                SELECT object_id, object_value, update_ts
                FROM stg.ordersystem_users
                WHERE (update_ts > %(ts)s)
                   OR (update_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY update_ts, object_id
                LIMIT %(limit)s
                """,
                parameters={
                    "ts": cur_ts.replace(tzinfo=None),
                    "oid": cur_oid,
                    "limit": BATCH_SIZE,
                },
            )
            if not rows:
                break

            prepared = []
            for object_id, object_value, _ in rows:
                try:
                    doc = str2json(object_value)
                except Exception:
                    continue
                user_id = (
                    _extract_any_id(doc.get("id"))
                    or _extract_any_id(doc.get("_id"))
                    or str(object_id).strip()
                )
                user_name = str(doc.get("name") or "").strip()
                user_login = str(doc.get("login") or "").strip()
                if not user_id or not user_name or not user_login:
                    continue
                prepared.append((user_id, user_name, user_login))

            with pg.get_conn() as conn, conn.cursor() as cur:
                if prepared:
                    execute_values(
                        cur,
                        """
                        INSERT INTO dds.dm_users (user_id, user_name, user_login)
                        VALUES %s
                        ON CONFLICT (user_id) DO UPDATE
                          SET user_name  = EXCLUDED.user_name,
                              user_login = EXCLUDED.user_login
                        """,
                        prepared,
                        page_size=1000,
                    )
                new_ts, new_oid = rows[-1][2], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_USERS,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            processed_total += len(prepared)
            cur_ts, cur_oid = rows[-1][2], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break
        return processed_total

    @task(task_id="dds_dm_restaurants_load_incremental")
    def dds_dm_restaurants_load_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS dds;

            CREATE TABLE IF NOT EXISTS dds.dm_restaurants (
                id              SERIAL     PRIMARY KEY,
                restaurant_id   VARCHAR    NOT NULL,
                restaurant_name VARCHAR    NOT NULL,
                active_from     TIMESTAMP  NOT NULL,
                active_to       TIMESTAMP  NOT NULL
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = 'dds' AND indexname = 'dm_restaurants_active_idx'
              ) THEN
                CREATE INDEX dm_restaurants_active_idx
                  ON dds.dm_restaurants (restaurant_id, active_to);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        last_loaded_oid = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_RESTAURANTS,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(
                        payload.get("last_loaded_ts", "1970-01-01T00:00:00+00:00")
                    ).replace("Z", "+00:00")
                    dt = datetime.fromisoformat(raw_ts)
                    last_loaded_ts = (
                        dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                    )
                    last_loaded_oid = (
                        str(payload.get("last_loaded_object_id", "")) or ""
                    )
                except Exception:
                    pass

        processed_total, cur_ts, cur_oid = 0, last_loaded_ts, last_loaded_oid
        while True:
            rows = pg.get_records(
                """
                SELECT object_id, object_value, update_ts
                FROM stg.ordersystem_restaurants
                WHERE (update_ts > %(ts)s)
                   OR (update_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY update_ts, object_id
                LIMIT %(limit)s
                """,
                parameters={
                    "ts": cur_ts.replace(tzinfo=None),
                    "oid": cur_oid,
                    "limit": BATCH_SIZE,
                },
            )
            if not rows:
                break

            with pg.get_conn() as conn, conn.cursor() as cur:
                for object_id, object_value, upd_ts in rows:
                    try:
                        doc = str2json(object_value)
                    except Exception:
                        continue

                    rid = (
                        _extract_any_id(doc.get("id"))
                        or _extract_any_id(doc.get("_id"))
                        or str(object_id).strip()
                    )
                    rname = str(doc.get("name") or "").strip()
                    if not rid or not rname:
                        continue

                    new_from = _dt_no_micro(upd_ts)

                    cur.execute(
                        "SELECT id, restaurant_name FROM dds.dm_restaurants WHERE restaurant_id = %s AND active_to = %s",
                        (rid, FAR_FUTURE_TS),
                    )
                    current = cur.fetchone()

                    if current is None:
                        cur.execute(
                            """
                            INSERT INTO dds.dm_restaurants (restaurant_id, restaurant_name, active_from, active_to)
                            VALUES (%s, %s, %s, %s)
                            """,
                            (rid, rname, new_from, FAR_FUTURE_TS),
                        )
                        processed_total += 1
                    else:
                        cur_id, cur_name = current
                        if cur_name != rname:
                            cur.execute(
                                "UPDATE dds.dm_restaurants SET active_to = %s WHERE id = %s",
                                (new_from, cur_id),
                            )
                            cur.execute(
                                """
                                INSERT INTO dds.dm_restaurants (restaurant_id, restaurant_name, active_from, active_to)
                                VALUES (%s, %s, %s, %s)
                                """,
                                (rid, rname, new_from, FAR_FUTURE_TS),
                            )
                            processed_total += 1

                new_ts, new_oid = rows[-1][2], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_RESTAURANTS,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            cur_ts, cur_oid = rows[-1][2], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break
        return processed_total

    @task(task_id="dds_dm_products_load_incremental")
    def dds_dm_products_load_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS dds;

            CREATE TABLE IF NOT EXISTS dds.dm_products (
                id              SERIAL          PRIMARY KEY,
                restaurant_id   INTEGER         NOT NULL,
                product_id      VARCHAR         NOT NULL,
                product_name    VARCHAR         NOT NULL,
                product_price   NUMERIC(14, 2)  NOT NULL DEFAULT 0 CHECK (product_price >= 0),
                active_from     TIMESTAMP       NOT NULL,
                active_to       TIMESTAMP       NOT NULL
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = 'dds' AND indexname = 'dm_products_active_idx'
              ) THEN
                CREATE INDEX dm_products_active_idx ON dds.dm_products (product_id, active_to);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        last_loaded_oid = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_PRODUCTS,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(
                        payload.get("last_loaded_ts", "1970-01-01T00:00:00+00:00")
                    ).replace("Z", "+00:00")
                    dt = datetime.fromisoformat(raw_ts)
                    last_loaded_ts = (
                        dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                    )
                    last_loaded_oid = (
                        str(payload.get("last_loaded_object_id", "")) or ""
                    )
                except Exception:
                    pass

        processed_total, cur_ts, cur_oid = 0, last_loaded_ts, last_loaded_oid
        while True:
            rows = pg.get_records(
                """
                SELECT object_id, object_value, update_ts
                FROM stg.ordersystem_restaurants
                WHERE (update_ts > %(ts)s)
                   OR (update_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY update_ts, object_id
                LIMIT %(limit)s
                """,
                parameters={
                    "ts": cur_ts.replace(tzinfo=None),
                    "oid": cur_oid,
                    "limit": BATCH_SIZE,
                },
            )
            if not rows:
                break

            with pg.get_conn() as conn, conn.cursor() as cur:
                for object_id, object_value, upd_ts in rows:
                    new_from = _dt_no_micro(upd_ts)
                    try:
                        doc = str2json(object_value)
                    except Exception:
                        continue

                    rest_src_id = (
                        _extract_any_id(doc.get("id"))
                        or _extract_any_id(doc.get("_id"))
                        or str(object_id).strip()
                    )
                    if not rest_src_id:
                        continue

                    cur.execute(
                        """
                        SELECT id
                        FROM dds.dm_restaurants
                        WHERE restaurant_id = %s
                          AND active_from <= %s AND active_to > %s
                        ORDER BY active_from DESC LIMIT 1
                        """,
                        (rest_src_id, new_from, new_from),
                    )
                    rest_ver = cur.fetchone()
                    if rest_ver is None:
                        cur.execute(
                            "SELECT id FROM dds.dm_restaurants WHERE restaurant_id = %s AND active_to = %s",
                            (rest_src_id, FAR_FUTURE_TS),
                        )
                        rest_ver = cur.fetchone()
                        if rest_ver is None:
                            continue
                    rest_ver_id = rest_ver[0]

                    menu = None
                    for key in ("menu", "menus", "products", "items", "menu_items"):
                        arr = doc.get(key)
                        if isinstance(arr, list):
                            menu = arr
                            break
                    if not isinstance(menu, list):
                        continue

                    for item in menu:
                        if not isinstance(item, dict):
                            continue
                        pid = (
                            _extract_any_id(item.get("id"))
                            or _extract_any_id(item.get("_id"))
                            or str(item.get("product_id") or "").strip()
                        )
                        pname = str(
                            item.get("name") or item.get("product_name") or ""
                        ).strip()
                        price_raw = (
                            item.get("price")
                            or item.get("price_current")
                            or item.get("cost")
                            or 0
                        )
                        if not pid or not pname:
                            continue
                        pprice = _price_to_dec2(price_raw)

                        cur.execute(
                            """
                            SELECT id, product_name, product_price, restaurant_id
                            FROM dds.dm_products
                            WHERE product_id = %s AND active_to = %s
                            ORDER BY id DESC LIMIT 1
                            """,
                            (pid, FAR_FUTURE_TS),
                        )
                        cur_prod = cur.fetchone()

                        if cur_prod is None:
                            cur.execute(
                                """
                                INSERT INTO dds.dm_products
                                  (restaurant_id, product_id, product_name, product_price, active_from, active_to)
                                VALUES (%s, %s, %s, %s, %s, %s)
                                """,
                                (
                                    rest_ver_id,
                                    pid,
                                    pname,
                                    pprice,
                                    new_from,
                                    FAR_FUTURE_TS,
                                ),
                            )
                            processed_total += 1
                        else:
                            cur_id, cur_name, cur_price, cur_rest_ver_id = cur_prod
                            if (
                                (cur_name != pname)
                                or (Decimal(cur_price) != pprice)
                                or (cur_rest_ver_id != rest_ver_id)
                            ):
                                cur.execute(
                                    "UPDATE dds.dm_products SET active_to = %s WHERE id = %s",
                                    (new_from, cur_id),
                                )
                                cur.execute(
                                    """
                                    INSERT INTO dds.dm_products
                                      (restaurant_id, product_id, product_name, product_price, active_from, active_to)
                                    VALUES (%s, %s, %s, %s, %s, %s)
                                    """,
                                    (
                                        rest_ver_id,
                                        pid,
                                        pname,
                                        pprice,
                                        new_from,
                                        FAR_FUTURE_TS,
                                    ),
                                )
                                processed_total += 1

                new_ts, new_oid = rows[-1][2], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_PRODUCTS,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            cur_ts, cur_oid = rows[-1][2], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break
        return processed_total

    @task(task_id="dds_dm_timestamps_load_incremental")
    def dds_dm_timestamps_load_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS dds;

            CREATE TABLE IF NOT EXISTS dds.dm_timestamps (
                id    SERIAL PRIMARY KEY,
                ts    TIMESTAMP NOT NULL,
                year  SMALLINT  NOT NULL CHECK (year >= 2022 AND year < 2500),
                month SMALLINT  NOT NULL CHECK (month >= 1 AND month <= 12),
                day   SMALLINT  NOT NULL CHECK (day >= 1 AND day <= 31),
                time  TIME      NOT NULL,
                date  DATE      NOT NULL
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = 'dds' AND indexname = 'dm_timestamps_ts_uindex'
              ) THEN
                CREATE UNIQUE INDEX dm_timestamps_ts_uindex ON dds.dm_timestamps(ts);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        last_loaded_oid = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_TIMESTAMPS,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(
                        payload.get("last_loaded_ts", "1970-01-01T00:00:00+00:00")
                    ).replace("Z", "+00:00")
                    dt = datetime.fromisoformat(raw_ts)
                    last_loaded_ts = (
                        dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                    )
                    last_loaded_oid = (
                        str(payload.get("last_loaded_object_id", "")) or ""
                    )
                except Exception:
                    pass

        processed_total, cur_ts, cur_oid = 0, last_loaded_ts, last_loaded_oid
        while True:
            rows = pg.get_records(
                """
                SELECT object_id, object_value, update_ts
                FROM stg.ordersystem_orders
                WHERE (update_ts > %(ts)s)
                   OR (update_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY update_ts, object_id
                LIMIT %(limit)s
                """,
                parameters={
                    "ts": cur_ts.replace(tzinfo=None),
                    "oid": cur_oid,
                    "limit": BATCH_SIZE,
                },
            )
            if not rows:
                break

            vals_map = {}
            for object_id, object_value, upd_ts in rows:
                try:
                    doc = str2json(object_value)
                    final_dt = _extract_final_ts(doc)
                except Exception:
                    final_dt = None

                if not final_dt:
                    final_dt = _dt_no_micro(upd_ts)
                else:
                    final_dt = _dt_no_micro(final_dt)

                ts = final_dt
                y, m, d = ts.year, ts.month, ts.day
                date_part = ts.date()
                time_part = ts.time().replace(microsecond=0)
                if ts not in vals_map:
                    vals_map[ts] = (ts, y, m, d, time_part, date_part)

            batch_vals = list(vals_map.values())
            with pg.get_conn() as conn, conn.cursor() as cur:
                if batch_vals:
                    execute_values(
                        cur,
                        """
                        INSERT INTO dds.dm_timestamps (ts, year, month, day, time, date)
                        VALUES %s
                        ON CONFLICT (ts) DO NOTHING
                        """,
                        batch_vals,
                        page_size=1000,
                    )

                new_ts, new_oid = rows[-1][2], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_TIMESTAMPS,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            processed_total += len(batch_vals)
            cur_ts, cur_oid = rows[-1][2], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break
        return processed_total

    @task(task_id="dds_dm_orders_load_incremental")
    def dds_dm_orders_load_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS dds;

            CREATE TABLE IF NOT EXISTS dds.dm_orders (
                id             SERIAL   PRIMARY KEY,
                order_key      VARCHAR  NOT NULL,
                order_status   VARCHAR  NOT NULL,
                restaurant_id  INTEGER  NOT NULL,
                timestamp_id   INTEGER  NOT NULL,
                user_id        INTEGER  NOT NULL
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = 'dds' AND indexname = 'dm_orders_order_key_uindex'
              ) THEN
                CREATE UNIQUE INDEX dm_orders_order_key_uindex ON dds.dm_orders(order_key);
              END IF;
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = 'dds' AND indexname = 'dm_orders_dim_idx'
              ) THEN
                CREATE INDEX dm_orders_dim_idx ON dds.dm_orders(restaurant_id, timestamp_id, user_id);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        last_loaded_oid = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_ORDERS,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(
                        payload.get("last_loaded_ts", "1970-01-01T00:00:00+00:00")
                    ).replace("Z", "+00:00")
                    dt = datetime.fromisoformat(raw_ts)
                    last_loaded_ts = (
                        dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                    )
                    last_loaded_oid = (
                        str(payload.get("last_loaded_object_id", "")) or ""
                    )
                except Exception:
                    pass

        processed_total, cur_ts, cur_oid = 0, last_loaded_ts, last_loaded_oid
        while True:
            rows = pg.get_records(
                """
                SELECT object_id, object_value, update_ts
                FROM stg.ordersystem_orders
                WHERE (update_ts > %(ts)s)
                   OR (update_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY update_ts, object_id
                LIMIT %(limit)s
                """,
                parameters={
                    "ts": cur_ts.replace(tzinfo=None),
                    "oid": cur_oid,
                    "limit": BATCH_SIZE,
                },
            )
            if not rows:
                break

            batch = []
            with pg.get_conn() as conn, conn.cursor() as cur:
                for object_id, object_value, upd_ts in rows:
                    try:
                        doc = str2json(object_value)
                    except Exception:
                        continue

                    order_key = str(doc.get("id") or object_id).strip()
                    if not order_key:
                        continue

                    user_src_id = ""
                    for key in ("user", "client", "customer"):
                        if isinstance(doc.get(key), (dict, str)):
                            user_src_id = _extract_any_id(doc.get(key))
                            if user_src_id:
                                break
                    if not user_src_id:
                        for key in ("user_id", "client_id", "customer_id"):
                            if doc.get(key) is not None:
                                user_src_id = _extract_any_id(doc.get(key))
                                if user_src_id:
                                    break

                    rest_src_id = ""
                    if isinstance(doc.get("restaurant"), (dict, str)):
                        rest_src_id = _extract_any_id(doc.get("restaurant"))
                    if not rest_src_id:
                        for key in ("restaurant_id", "rest_id", "place_id"):
                            if doc.get(key) is not None:
                                rest_src_id = _extract_any_id(doc.get(key))
                                if rest_src_id:
                                    break

                    if not user_src_id or not rest_src_id:
                        continue

                    final_ts = _extract_final_ts(doc) or _dt_no_micro(upd_ts)
                    final_ts = _dt_no_micro(final_ts)
                    order_status = _extract_order_status(doc)

                    cur.execute(
                        "SELECT id FROM dds.dm_users WHERE user_id = %s", (user_src_id,)
                    )
                    user_row = cur.fetchone()
                    if user_row is None:
                        continue
                    user_id = user_row[0]

                    cur.execute(
                        """
                        SELECT id
                        FROM dds.dm_restaurants
                        WHERE restaurant_id = %s
                          AND active_from <= %s AND active_to > %s
                        ORDER BY active_from DESC LIMIT 1
                        """,
                        (rest_src_id, final_ts, final_ts),
                    )
                    rest_row = cur.fetchone()
                    if rest_row is None:
                        cur.execute(
                            "SELECT id FROM dds.dm_restaurants WHERE restaurant_id = %s AND active_to = %s",
                            (rest_src_id, FAR_FUTURE_TS),
                        )
                        rest_row = cur.fetchone()
                        if rest_row is None:
                            continue
                    restaurant_id = rest_row[0]

                    cur.execute(
                        "SELECT id FROM dds.dm_timestamps WHERE ts = %s", (final_ts,)
                    )
                    ts_row = cur.fetchone()
                    if ts_row is None:
                        y, m, d = final_ts.year, final_ts.month, final_ts.day
                        date_part = final_ts.date()
                        time_part = final_ts.time().replace(microsecond=0)
                        cur.execute(
                            """
                            INSERT INTO dds.dm_timestamps (ts, year, month, day, time, date)
                            VALUES (%s, %s, %s, %s, %s, %s)
                            ON CONFLICT (ts) DO NOTHING
                            """,
                            (final_ts, y, m, d, time_part, date_part),
                        )
                        cur.execute(
                            "SELECT id FROM dds.dm_timestamps WHERE ts = %s",
                            (final_ts,),
                        )
                        ts_row = cur.fetchone()
                        if ts_row is None:
                            continue
                    timestamp_id = ts_row[0]

                    batch.append(
                        (order_key, order_status, restaurant_id, timestamp_id, user_id)
                    )

                if batch:
                    execute_values(
                        cur,
                        """
                        INSERT INTO dds.dm_orders
                          (order_key, order_status, restaurant_id, timestamp_id, user_id)
                        VALUES %s
                        ON CONFLICT (order_key) DO UPDATE
                          SET order_status  = EXCLUDED.order_status,
                              restaurant_id = EXCLUDED.restaurant_id,
                              timestamp_id  = EXCLUDED.timestamp_id,
                              user_id       = EXCLUDED.user_id
                        """,
                        batch,
                        page_size=1000,
                    )

                new_ts, new_oid = rows[-1][2], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_ORDERS,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            processed_total += len(batch)
            cur_ts, cur_oid = rows[-1][2], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break
        return processed_total

    @task(task_id="dds_fct_product_sales_load_incremental")
    def dds_fct_product_sales_load_incremental():
        """
        """
        from decimal import Decimal

        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS dds;

            CREATE TABLE IF NOT EXISTS dds.fct_product_sales (
                id             SERIAL         PRIMARY KEY,
                product_id     INTEGER        NOT NULL,
                order_id       INTEGER        NOT NULL,
                count          INTEGER        NOT NULL,
                price          NUMERIC(19,5)  NOT NULL,
                total_sum      NUMERIC(19,5)  NOT NULL,
                bonus_payment  NUMERIC(19,5)  NOT NULL DEFAULT 0,
                bonus_grant    NUMERIC(19,5)  NOT NULL DEFAULT 0
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = 'dds' AND indexname = 'fct_product_sales_uq'
              ) THEN
                CREATE UNIQUE INDEX fct_product_sales_uq
                  ON dds.fct_product_sales(order_id, product_id);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

        def dec5(v: Any) -> Decimal:
            try:
                if v is None:
                    return Decimal("0.00000")
                d = Decimal(str(v).replace(",", "."))
                return d.quantize(Decimal("0.00000"))
            except Exception:
                return Decimal("0.00000")

        def to_int(v: Any, default: int = 1) -> int:
            try:
                return int(Decimal(str(v)))
            except Exception:
                return default

        def pick_items(doc: dict):
            for k in ("order_items", "items", "products", "positions", "dishes"):
                arr = doc.get(k)
                if isinstance(arr, list):
                    return arr
            return []

        def load_bonus_map(
            order_ids: List[str],
        ) -> Dict[Tuple[str, str], Tuple[Decimal, Decimal]]:
            """
            """
            candidates = ["stg.bonussystem_events", "stg.bonus_system_events"]
            rows = []
            for tbl in candidates:
                try:
                    rows = pg.get_records(
                        f"""
                        SELECT event_value
                        FROM {tbl}
                        WHERE
                          (
                            (event_value::jsonb ->> 'event_type') = 'bonus_transaction'
                            OR (event_value::jsonb ->> 'type')     = 'bonus_transaction'
                            OR (event_value::jsonb ->> 'event')    = 'bonus_transaction'
                          )
                          AND (
                            (event_value::jsonb ->> 'order_id')                 = ANY(%(ids)s)
                            OR (event_value::jsonb -> 'order' ->> 'id')         = ANY(%(ids)s)
                            OR (event_value::jsonb -> 'order' ->> '$oid')       = ANY(%(ids)s)
                            OR (event_value::jsonb -> 'payload' ->> 'order_id') = ANY(%(ids)s)
                            OR (event_value::jsonb -> 'order' -> 'id' ->> '$oid') = ANY(%(ids)s)
                          )
                        """,
                        parameters={"ids": order_ids},
                    )
                    break
                except Exception:
                    rows = []
            if not rows:
                return {}

            def deep_get(d, *path):
                cur = d
                for p in path:
                    if isinstance(cur, dict):
                        cur = cur.get(p)
                    else:
                        return None
                return cur

            result: Dict[Tuple[str, str], Tuple[Decimal, Decimal]] = {}
            for (event_value,) in rows:
                try:
                    ev = (
                        event_value
                        if isinstance(event_value, dict)
                        else str2json(event_value)
                    )
                except Exception:
                    continue

                order_src = _extract_any_id(
                    ev.get("order_id")
                    or ev.get("order")
                    or deep_get(ev, "payload", "order_id")
                    or deep_get(ev, "order", "id")
                )
                product_src = _extract_any_id(
                    ev.get("product_id")
                    or ev.get("product")
                    or deep_get(ev, "payload", "product_id")
                    or deep_get(ev, "product", "id")
                )
                if not order_src or not product_src:
                    continue

                pay = dec5(
                    ev.get("bonus_payment")
                    or deep_get(ev, "payload", "bonus_payment")
                    or deep_get(ev, "data", "bonus_payment")
                    or 0
                )
                grant = dec5(
                    ev.get("bonus_grant")
                    or deep_get(ev, "payload", "bonus_grant")
                    or deep_get(ev, "data", "bonus_grant")
                    or 0
                )
                if pay == 0 and grant == 0:
                    amount = dec5(
                        ev.get("amount")
                        or ev.get("value")
                        or deep_get(ev, "payload", "amount")
                        or deep_get(ev, "payload", "value")
                        or 0
                    )
                    direction = str(
                        ev.get("direction")
                        or ev.get("operation")
                        or ev.get("transaction_type")
                        or deep_get(ev, "payload", "direction")
                        or deep_get(ev, "payload", "operation")
                        or ""
                    ).upper()
                    if amount != 0:
                        if direction in ("WITHDRAW", "DEBIT", "PAYMENT", "SPEND"):
                            pay = abs(amount)
                        elif direction in ("GRANT", "CREDIT", "ACCRUAL"):
                            grant = abs(amount)
                        else:
                            if amount < 0:
                                pay = abs(amount)
                            else:
                                grant = amount

                key = (order_src, product_src)
                old = result.get(key, (dec5(0), dec5(0)))
                result[key] = (old[0] + pay, old[1] + grant)

            return result

        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        last_loaded_oid = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_FCT_SALES,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(
                        payload.get("last_loaded_ts", "1970-01-01T00:00:00+00:00")
                    ).replace("Z", "+00:00")
                    dt = datetime.fromisoformat(raw_ts)
                    last_loaded_ts = (
                        dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                    )
                    last_loaded_oid = (
                        str(payload.get("last_loaded_object_id", "")) or ""
                    )
                except Exception:
                    pass

        processed_total, cur_ts, cur_oid = 0, last_loaded_ts, last_loaded_oid

        while True:
            rows = pg.get_records(
                """
                SELECT object_id, object_value, update_ts
                FROM stg.ordersystem_orders
                WHERE (update_ts > %(ts)s)
                   OR (update_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY update_ts ASC, object_id ASC
                    LIMIT %(limit)s
                """,
                parameters={
                    "ts": cur_ts.replace(tzinfo=None),
                    "oid": cur_oid,
                    "limit": BATCH_SIZE,
                },
            )
            if not rows:
                break

            orders_batch = {}
            order_keys: List[str] = []
            for object_id, object_value, upd_ts in rows:
                try:
                    doc = str2json(object_value)
                except Exception:
                    continue

                order_key = str(doc.get("id") or object_id).strip()
                if not order_key:
                    continue

                final_ts = _extract_final_ts(doc) or _dt_no_micro(upd_ts)
                final_ts = _dt_no_micro(final_ts)

                items = pick_items(doc)
                parsed_items = []
                for it in items:
                    if not isinstance(it, dict):
                        continue
                    pid_src = _extract_any_id(
                        it.get("product_id")
                        or it.get("id")
                        or it.get("_id")
                        or it.get("product")
                    )
                    if not pid_src:
                        continue
                    qty = to_int(
                        it.get("quantity") or it.get("qty") or it.get("cnt") or 1, 1
                    )
                    price = (
                        it.get("price")
                        or it.get("price_current")
                        or it.get("cost")
                        or None
                    )
                    parsed_items.append((pid_src, qty, price))
                orders_batch[order_key] = {"final_ts": final_ts, "items": parsed_items}
                order_keys.append(order_key)

            bonus_map = load_bonus_map(order_keys)

            to_upsert = []
            with pg.get_conn() as conn, conn.cursor() as cur:
                for order_key, payload in orders_batch.items():
                    final_ts = payload["final_ts"]
                    cur.execute(
                        "SELECT id FROM dds.dm_orders WHERE order_key = %s",
                        (order_key,),
                    )
                    order_row = cur.fetchone()
                    if order_row is None:
                        continue
                    order_id = order_row[0]

                    agg = {}
                    for pid_src, qty, price_raw in payload["items"]:
                        cur.execute(
                            """
                            SELECT id, product_price
                            FROM dds.dm_products
                            WHERE product_id = %s
                              AND active_from <= %s
                              AND active_to > %s
                            ORDER BY active_from DESC LIMIT 1
                            """,
                            (pid_src, final_ts, final_ts),
                        )
                        pv = cur.fetchone()
                        if pv is None:
                            cur.execute(
                                """
                                SELECT id, product_price
                                FROM dds.dm_products
                                WHERE product_id = %s
                                  AND active_to = %s
                                ORDER BY id DESC LIMIT 1
                                """,
                                (pid_src, FAR_FUTURE_TS),
                            )
                            pv = cur.fetchone()
                            if pv is None:
                                continue
                        pv_id, pv_price = pv

                        price = price_raw if price_raw is not None else pv_price
                        price = dec5(price)
                        total = (price * Decimal(qty)).quantize(Decimal("0.00000"))

                        b_pay, b_grant = bonus_map.get(
                            (order_key, pid_src), (dec5(0), dec5(0))
                        )

                        if pv_id not in agg:
                            agg[pv_id] = {
                                "count": 0,
                                "total_sum": Decimal("0.00000"),
                                "price": price,
                                "bonus_payment": Decimal("0.00000"),
                                "bonus_grant": Decimal("0.00000"),
                            }
                        agg[pv_id]["count"] += qty
                        agg[pv_id]["total_sum"] = (
                            agg[pv_id]["total_sum"] + total
                        ).quantize(Decimal("0.00000"))
                        agg[pv_id]["bonus_payment"] = (
                            agg[pv_id]["bonus_payment"] + b_pay
                        ).quantize(Decimal("0.00000"))
                        agg[pv_id]["bonus_grant"] = (
                            agg[pv_id]["bonus_grant"] + b_grant
                        ).quantize(Decimal("0.00000"))

                    for pv_id, a in agg.items():
                        to_upsert.append(
                            (
                                pv_id,
                                order_id,
                                a["count"],
                                a["price"],
                                a["total_sum"],
                                a["bonus_payment"],
                                a["bonus_grant"],
                            )
                        )

                if to_upsert:
                    execute_values(
                        cur,
                        """
                        INSERT INTO dds.fct_product_sales
                        (product_id, order_id, count, price, total_sum, bonus_payment, bonus_grant)
                        VALUES %s ON CONFLICT (order_id, product_id) DO
                        UPDATE
                            SET count = EXCLUDED.count,
                            price = EXCLUDED.price,
                            total_sum = EXCLUDED.total_sum,
                            bonus_payment = EXCLUDED.bonus_payment,
                            bonus_grant = EXCLUDED.bonus_grant
                        """,
                        to_upsert,
                        page_size=1000,
                    )

                new_ts, new_oid = rows[-1][2], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json) ON CONFLICT (workflow_key) DO
                    UPDATE
                        SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_FCT_SALES,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            processed_total += len(to_upsert)
            cur_ts, cur_oid = rows[-1][2], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break

        return processed_total

    (
        dds_dm_users_load_incremental()
        >> dds_dm_restaurants_load_incremental()
        >> dds_dm_products_load_incremental()
        >> dds_dm_timestamps_load_incremental()
        >> dds_dm_orders_load_incremental()
        >> dds_fct_product_sales_load_incremental()
    )


dds_users_dag = sprint5_example_dds_users()
