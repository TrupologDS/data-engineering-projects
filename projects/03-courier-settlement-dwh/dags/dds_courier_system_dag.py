from datetime import timedelta, datetime
import json
import pendulum

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


BATCH_SIZE = 1000
FAR_FUTURE_TS = datetime(2099, 12, 31, 0, 0, 0)

WF_KEY_COURIERS = "dds.dm_couriers"
WF_KEY_FCT_DELIV = "dds.fct_deliveries"


@dag(
    dag_id="dds_courier_system",
    schedule_interval="0/30 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint6", "dds", "courier"],
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def dds_courier_system():
    @task(task_id="ensure_dds_courier_structures")
    def ensure_dds_courier_structures():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS dds;

            CREATE TABLE IF NOT EXISTS dds.dm_couriers (
                id            SERIAL      PRIMARY KEY,
                courier_id    VARCHAR     NOT NULL,
                courier_name  VARCHAR     NOT NULL,
                active_from   TIMESTAMP   NOT NULL,
                active_to     TIMESTAMP   NOT NULL
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes WHERE schemaname='dds' AND indexname='dm_couriers_active_idx'
              ) THEN
                CREATE INDEX dm_couriers_active_idx ON dds.dm_couriers(courier_id, active_to);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.fct_deliveries (
                id           SERIAL         PRIMARY KEY,
                delivery_id  VARCHAR        NOT NULL UNIQUE,
                order_id     INTEGER        NOT NULL,
                courier_id   INTEGER        NOT NULL,
                order_ts     TIMESTAMP      NOT NULL,
                delivery_ts  TIMESTAMP,
                rate         INTEGER,
                tip_sum      NUMERIC(14,2)  DEFAULT 0,
                address      TEXT
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes WHERE schemaname='dds' AND indexname='fct_deliveries_ord_idx'
              ) THEN
                CREATE INDEX fct_deliveries_ord_idx ON dds.fct_deliveries(order_id);
              END IF;
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes WHERE schemaname='dds' AND indexname='fct_deliveries_cour_idx'
              ) THEN
                CREATE INDEX fct_deliveries_cour_idx ON dds.fct_deliveries(courier_id);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );

            DO $$
            BEGIN
              BEGIN
                ALTER TABLE dds.dm_orders ADD COLUMN courier_id INTEGER;
              EXCEPTION WHEN duplicate_column THEN
                NULL;
              END;

              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes WHERE schemaname='dds' AND indexname='dm_orders_courier_idx'
              ) THEN
                CREATE INDEX dm_orders_courier_idx ON dds.dm_orders(courier_id);
              END IF;
            END $$;
            """
        )

    @task(task_id="dds_dm_couriers_load_incremental")
    def dds_dm_couriers_load_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        last_loaded_ts = datetime(1970, 1, 1)
        last_loaded_id = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_COURIERS,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(payload.get("last_loaded_ts", "1970-01-01T00:00:00"))
                    last_loaded_ts = datetime.fromisoformat(raw_ts)
                    last_loaded_id = str(payload.get("last_loaded_object_id", "") or "")
                except Exception:
                    pass

        processed = 0
        cur_ts, cur_oid = last_loaded_ts, last_loaded_id

        while True:
            rows = pg.get_records(
                """
                SELECT object_id, name, load_ts
                FROM stg.courier_api_couriers
                WHERE (load_ts > %(ts)s) OR (load_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY load_ts, object_id
                LIMIT %(limit)s
                """,
                parameters={"ts": cur_ts, "oid": cur_oid, "limit": BATCH_SIZE},
            )
            if not rows:
                break

            with pg.get_conn() as conn, conn.cursor() as cur:
                for object_id, name, load_ts in rows:
                    if not object_id or not name:
                        continue

                    cur.execute(
                        """
                        SELECT id, courier_name
                        FROM dds.dm_couriers
                        WHERE courier_id = %s AND active_to = %s
                        ORDER BY id DESC LIMIT 1
                        """,
                        (object_id, FAR_FUTURE_TS),
                    )
                    current = cur.fetchone()

                    new_from = load_ts
                    if current is None:
                        cur.execute(
                            """
                            INSERT INTO dds.dm_couriers
                              (courier_id, courier_name, active_from, active_to)
                            VALUES (%s, %s, %s, %s)
                            """,
                            (object_id, name, new_from, FAR_FUTURE_TS),
                        )
                        processed += 1
                    else:
                        cur_id, cur_name = current
                        if cur_name != name:
                            cur.execute(
                                "UPDATE dds.dm_couriers SET active_to = %s WHERE id = %s",
                                (new_from, cur_id),
                            )
                            cur.execute(
                                """
                                INSERT INTO dds.dm_couriers
                                  (courier_id, courier_name, active_from, active_to)
                                VALUES (%s, %s, %s, %s)
                                """,
                                (object_id, name, new_from, FAR_FUTURE_TS),
                            )
                            processed += 1

                new_ts, new_oid = rows[-1][2], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_COURIERS,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(sep=" "),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            cur_ts, cur_oid = rows[-1][2], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break

        return processed

    @task(task_id="dds_fct_deliveries_load_incremental")
    def dds_fct_deliveries_load_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        last_loaded_ts = datetime(1970, 1, 1)
        last_loaded_oid = ""
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_FCT_DELIV,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    raw_ts = str(payload.get("last_loaded_ts", "1970-01-01 00:00:00"))
                    last_loaded_ts = datetime.fromisoformat(raw_ts)
                    last_loaded_oid = str(payload.get("last_loaded_object_id", "") or "")
                except Exception:
                    pass

        processed = 0
        cur_ts, cur_oid = last_loaded_ts, last_loaded_oid

        while True:
            rows = pg.get_records(
                """
                SELECT object_id, order_id, courier_id, order_ts, delivery_ts, rate, tip_sum, address, load_ts
                FROM stg.courier_api_deliveries
                WHERE (load_ts > %(ts)s) OR (load_ts = %(ts)s AND object_id > %(oid)s)
                ORDER BY load_ts, object_id
                LIMIT %(limit)s
                """,
                parameters={"ts": cur_ts, "oid": cur_oid, "limit": BATCH_SIZE},
            )
            if not rows:
                break

            to_upsert = []
            with pg.get_conn() as conn, conn.cursor() as cur:
                for (
                    delivery_id,
                    order_key,
                    courier_src,
                    order_ts,
                    delivery_ts,
                    rate,
                    tip_sum,
                    address,
                    _load_ts,
                ) in rows:
                    if not delivery_id or not order_key or not courier_src or not order_ts:
                        continue

                    cur.execute(
                        "SELECT id FROM dds.dm_orders WHERE order_key = %s",
                        (order_key,),
                    )
                    o = cur.fetchone()
                    if o is None:
                        continue
                    order_id = o[0]

                    cur.execute(
                        """
                        SELECT id
                        FROM dds.dm_couriers
                        WHERE courier_id = %s
                          AND active_from <= %s AND active_to > %s
                        ORDER BY active_from DESC LIMIT 1
                        """,
                        (courier_src, order_ts, order_ts),
                    )
                    cv = cur.fetchone()
                    if cv is None:
                        cur.execute(
                            """
                            SELECT id
                            FROM dds.dm_couriers
                            WHERE courier_id = %s AND active_to = %s
                            ORDER BY id DESC LIMIT 1
                            """,
                            (courier_src, FAR_FUTURE_TS),
                        )
                        cv = cur.fetchone()
                        if cv is None:
                            continue
                    courier_dk = cv[0]

                    to_upsert.append(
                        (
                            delivery_id,
                            order_id,
                            courier_dk,
                            order_ts,
                            delivery_ts,
                            rate,
                            tip_sum if tip_sum is not None else 0,
                            address,
                        )
                    )

                if to_upsert:
                    execute_values(
                        cur,
                        """
                        INSERT INTO dds.fct_deliveries
                          (delivery_id, order_id, courier_id, order_ts, delivery_ts, rate, tip_sum, address)
                        VALUES %s
                        ON CONFLICT (delivery_id) DO UPDATE
                          SET order_id    = EXCLUDED.order_id,
                              courier_id  = EXCLUDED.courier_id,
                              order_ts    = EXCLUDED.order_ts,
                              delivery_ts = EXCLUDED.delivery_ts,
                              rate        = EXCLUDED.rate,
                              tip_sum     = EXCLUDED.tip_sum,
                              address     = EXCLUDED.address
                        """,
                        to_upsert,
                        page_size=1000,
                    )

                new_ts, new_oid = rows[-1][-1], rows[-1][0]
                cur.execute(
                    """
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (
                        WF_KEY_FCT_DELIV,
                        json.dumps(
                            {
                                "last_loaded_ts": new_ts.isoformat(sep=" "),
                                "last_loaded_object_id": new_oid,
                            }
                        ),
                    ),
                )
                conn.commit()

            processed += len(to_upsert)
            cur_ts, cur_oid = rows[-1][-1], rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break

        return processed

    @task(task_id="enrich_dm_orders_with_courier")
    def enrich_dm_orders_with_courier():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        pg.run(
            """
            WITH last_del AS (
              SELECT DISTINCT ON (fd.order_id)
                     fd.order_id, fd.courier_id
              FROM dds.fct_deliveries fd
              ORDER BY fd.order_id, fd.delivery_ts DESC NULLS LAST, fd.id DESC
            )
            UPDATE dds.dm_orders o
               SET courier_id = ld.courier_id
            FROM last_del ld
            WHERE o.id = ld.order_id
              AND (o.courier_id IS DISTINCT FROM ld.courier_id);
            """
        )

    s = ensure_dds_courier_structures()
    c = dds_dm_couriers_load_incremental()
    f = dds_fct_deliveries_load_incremental()
    e = enrich_dm_orders_with_courier()

    s >> c >> f >> e


dds_courier_system_dag = dds_courier_system()
