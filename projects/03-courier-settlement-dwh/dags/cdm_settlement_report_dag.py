from datetime import timedelta
import json
import pendulum

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


DAG_ID = "cdm_settlement_report"
WF_KEY = "cdm_dm_settlement_report_workflow"


@dag(
    dag_id=DAG_ID,
    schedule_interval="0 3 * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "cdm"],
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def cdm_settlement_report():
    @task(task_id="load_dm_settlement_report_incremental")
    def load_dm_settlement_report_incremental():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS cdm;

            CREATE TABLE IF NOT EXISTS cdm.dm_settlement_report (
                id                           SERIAL         PRIMARY KEY,
                restaurant_id                VARCHAR        NOT NULL,
                restaurant_name              VARCHAR        NOT NULL,
                settlement_date              DATE           NOT NULL,
                orders_count                 INTEGER        NOT NULL,
                orders_total_sum             NUMERIC(19,5)  NOT NULL,
                orders_bonus_payment_sum     NUMERIC(19,5)  NOT NULL,
                orders_bonus_granted_sum     NUMERIC(19,5)  NOT NULL,
                order_processing_fee         NUMERIC(19,5)  NOT NULL,
                restaurant_reward_sum        NUMERIC(19,5)  NOT NULL
            );

            DO $$
            BEGIN
              IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname='cdm' AND indexname='dm_settlement_report_uq'
              ) THEN
                CREATE UNIQUE INDEX dm_settlement_report_uq
                  ON cdm.dm_settlement_report(restaurant_id, settlement_date);
              END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS cdm.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
            """
        )

        last_date = pendulum.date(1970, 1, 1)
        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM cdm.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY,),
            )
            row = cur.fetchone()
            if row and row[0]:
                try:
                    payload = json.loads(row[0]) if isinstance(row[0], str) else row[0]
                    ld = payload.get("last_settlement_date")
                    if ld:
                        last_date = pendulum.parse(str(ld)).date()
                except Exception:
                    pass

        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                  MIN(ts.ts::date) AS min_date,
                  MAX(ts.ts::date) AS max_date
                FROM dds.dm_orders o
                JOIN dds.dm_timestamps ts ON ts.id = o.timestamp_id
                WHERE o.order_status = 'CLOSED'
                """
            )
            r = cur.fetchone()
            min_d, max_d = (r[0], r[1]) if r else (None, None)

        if not min_d or not max_d:
            return 0
        if last_date > max_d:
            return 0

        from_date = max(min_d, last_date)

        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "DELETE FROM cdm.dm_settlement_report WHERE settlement_date >= %s",
                (from_date,),
            )

            events_table = None
            cur.execute("SELECT to_regclass('stg.bonussystem_events')")
            if cur.fetchone()[0]:
                events_table = "stg.bonussystem_events"
            else:
                cur.execute("SELECT to_regclass('stg.bonus_system_events')")
                if cur.fetchone()[0]:
                    events_table = "stg.bonus_system_events"

            cur.execute("DROP TABLE IF EXISTS tmp_order_bonus_stg")
            if events_table:
                cur.execute(
                    f"""
                    CREATE TEMP TABLE tmp_order_bonus_stg AS
                    WITH src AS (
                      SELECT event_value::jsonb AS ev
                      FROM {events_table}
                      WHERE (event_value::jsonb->>'event_type') = 'bonus_transaction'
                         OR (event_value::jsonb->>'type')       = 'bonus_transaction'
                         OR (event_value::jsonb->>'event')      = 'bonus_transaction'
                    ),
                    norm AS (
                      SELECT
                        COALESCE(
                          ev->>'order_id',
                          ev->'order'->>'id',
                          ev->'order'->>'$oid',
                          ev->'payload'->>'order_id',
                          ev->'order'->'id'->>'$oid'
                        ) AS order_key,

                        COALESCE(
                          NULLIF(ev->>'bonus_payment','')::numeric,
                          NULLIF(ev->'bonus_payment'->>'$numberDecimal','')::numeric,
                          NULLIF(ev->'payload'->>'bonus_payment','')::numeric,
                          NULLIF(ev->'payload'->'bonus_payment'->>'$numberDecimal','')::numeric,
                          NULLIF(ev->'data'->>'bonus_payment','')::numeric,
                          NULLIF(ev->'data'->'bonus_payment'->>'$numberDecimal','')::numeric
                        ) AS bonus_payment,

                        COALESCE(
                          NULLIF(ev->>'bonus_grant','')::numeric,
                          NULLIF(ev->'bonus_grant'->>'$numberDecimal','')::numeric,
                          NULLIF(ev->'payload'->>'bonus_grant','')::numeric,
                          NULLIF(ev->'payload'->'bonus_grant'->>'$numberDecimal','')::numeric,
                          NULLIF(ev->'data'->>'bonus_grant','')::numeric,
                          NULLIF(ev->'data'->'bonus_grant'->>'$numberDecimal','')::numeric
                        ) AS bonus_grant,

                        COALESCE(
                          NULLIF(ev->>'amount','')::numeric,
                          NULLIF(ev->>'value','')::numeric,
                          NULLIF(ev->'payload'->>'amount','')::numeric,
                          NULLIF(ev->'payload'->>'value','')::numeric,
                          NULLIF(ev->'amount'->>'$numberDecimal','')::numeric,
                          NULLIF(ev->'value'->>'$numberDecimal','')::numeric
                        ) AS amount_val,
                        COALESCE(
                          ev->>'direction',
                          ev->>'operation',
                          ev->>'transaction_type',
                          ev->'payload'->>'direction',
                          ev->'payload'->>'operation',
                          ''
                        ) AS direction
                      FROM src
                    ),
                    mapped AS (
                      SELECT
                        order_key,
                        COALESCE(
                          bonus_payment,
                          CASE
                            WHEN amount_val IS NOT NULL AND UPPER(direction) IN ('WITHDRAW','DEBIT','PAYMENT','SPEND')
                              THEN ABS(amount_val)
                            WHEN amount_val IS NOT NULL AND direction = '' AND amount_val < 0
                              THEN ABS(amount_val)
                            ELSE 0
                          END
                        )::numeric(19,5) AS bonus_payment,
                        COALESCE(
                          bonus_grant,
                          CASE
                            WHEN amount_val IS NOT NULL AND UPPER(direction) IN ('GRANT','CREDIT','ACCRUAL')
                              THEN ABS(amount_val)
                            WHEN amount_val IS NOT NULL AND direction = '' AND amount_val > 0
                              THEN amount_val
                            ELSE 0
                          END
                        )::numeric(19,5) AS bonus_grant
                      FROM norm
                    )
                    SELECT
                      order_key,
                      COALESCE(SUM(bonus_payment),0)::numeric(19,5) AS bonus_payment,
                      COALESCE(SUM(bonus_grant),0)::numeric(19,5)   AS bonus_grant
                    FROM mapped
                    WHERE order_key IS NOT NULL
                    GROUP BY order_key;
                    """
                )
            else:
                cur.execute(
                    """
                    CREATE TEMP TABLE tmp_order_bonus_stg (
                      order_key     varchar PRIMARY KEY,
                      bonus_payment numeric(19,5),
                      bonus_grant   numeric(19,5)
                    );
                    """
                )

            cur.execute(
                """
                INSERT INTO cdm.dm_settlement_report (
                    restaurant_id,
                    restaurant_name,
                    settlement_date,
                    orders_count,
                    orders_total_sum,
                    orders_bonus_payment_sum,
                    orders_bonus_granted_sum,
                    order_processing_fee,
                    restaurant_reward_sum
                )
                WITH closed_orders AS (
                  SELECT
                    o.id            AS order_id,
                    o.order_key     AS order_key,
                    dr.restaurant_id,
                    MAX(dr.restaurant_name) AS restaurant_name,
                    ts.ts::date     AS d
                  FROM dds.dm_orders o
                  JOIN dds.dm_timestamps ts ON ts.id = o.timestamp_id
                  JOIN dds.dm_restaurants dr ON dr.id = o.restaurant_id
                  WHERE o.order_status = 'CLOSED'
                    AND ts.ts::date >= %s
                  GROUP BY o.id, o.order_key, dr.restaurant_id, ts.ts::date
                ),
                order_totals AS (
                  SELECT order_id, COALESCE(SUM(total_sum),0)::numeric(19,5) AS total_sum
                  FROM dds.fct_product_sales
                  GROUP BY order_id
                ),
                order_bonus_fct AS (
                  SELECT
                    order_id,
                    COALESCE(SUM(bonus_payment),0)::numeric(19,5) AS bonus_payment,
                    COALESCE(SUM(bonus_grant),0)::numeric(19,5)   AS bonus_grant
                  FROM dds.fct_product_sales
                  GROUP BY order_id
                ),
                order_bonus_effective AS (
                  SELECT
                    c.order_id,
                    c.order_key,
                    CASE WHEN COALESCE(ofc.bonus_payment,0) > 0
                         THEN ofc.bonus_payment
                         ELSE COALESCE(stg.bonus_payment,0)
                    END::numeric(19,5) AS bonus_payment,
                    CASE WHEN COALESCE(ofc.bonus_grant,0) > 0
                         THEN ofc.bonus_grant
                         ELSE COALESCE(stg.bonus_grant,0)
                    END::numeric(19,5) AS bonus_grant
                  FROM closed_orders c
                  LEFT JOIN order_bonus_fct ofc ON ofc.order_id = c.order_id
                  LEFT JOIN tmp_order_bonus_stg stg ON stg.order_key = c.order_key
                )
                SELECT
                  c.restaurant_id,
                  MAX(c.restaurant_name)                                      AS restaurant_name,
                  c.d                                                         AS settlement_date,
                  COUNT(DISTINCT c.order_id)                                  AS orders_count,
                  COALESCE(SUM(ot.total_sum),0)::numeric(19,5)                AS orders_total_sum,
                  COALESCE(SUM(obe.bonus_payment),0)::numeric(19,5)           AS orders_bonus_payment_sum,
                  COALESCE(SUM(obe.bonus_grant),0)::numeric(19,5)             AS orders_bonus_granted_sum,
                  ROUND(COALESCE(SUM(ot.total_sum),0) * 0.25, 5)::numeric(19,5)
                                                                            AS order_processing_fee,
                  ROUND(
                    COALESCE(SUM(ot.total_sum),0)
                    - COALESCE(SUM(obe.bonus_payment),0)
                    - (COALESCE(SUM(ot.total_sum),0) * 0.25),
                  5)::numeric(19,5)                                           AS restaurant_reward_sum
                FROM closed_orders c
                LEFT JOIN order_totals ot ON ot.order_id = c.order_id
                LEFT JOIN order_bonus_effective obe ON obe.order_id = c.order_id
                GROUP BY c.restaurant_id, c.d
                """,
                (from_date,),
            )

            cur.execute(
                """
                INSERT INTO cdm.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%s, %s::json)
                ON CONFLICT (workflow_key) DO UPDATE
                  SET workflow_settings = EXCLUDED.workflow_settings
                """,
                (WF_KEY, json.dumps({"last_settlement_date": str(max_d)})),
            )
            conn.commit()

        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM cdm.dm_settlement_report WHERE settlement_date >= %s",
                (from_date,),
            )
            cnt = cur.fetchone()[0]
        return cnt

    load_dm_settlement_report_incremental()


cdm_settlement_report_dag = cdm_settlement_report()
