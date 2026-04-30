from datetime import timedelta
import json
import pendulum

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

DAG_ID = "cdm_courier_ledger"
WF_KEY = "cdm_dm_courier_ledger_workflow"
FAR_FUTURE = "2099-12-31 00:00:00"


@dag(
    dag_id=DAG_ID,
    schedule_interval="15 3 * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint6", "cdm", "courier"],
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def cdm_courier_ledger():
    @task(task_id="build_dm_courier_ledger_prev_month")
    def build_dm_courier_ledger_prev_month():
        pg = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        pg.run(
            """
            CREATE SCHEMA IF NOT EXISTS cdm;

            CREATE TABLE IF NOT EXISTS cdm.dm_courier_ledger (
              id                    SERIAL PRIMARY KEY,
              courier_id            VARCHAR NOT NULL,
              courier_name          VARCHAR NOT NULL,
              settlement_year       SMALLINT NOT NULL,
              settlement_month      SMALLINT NOT NULL CHECK (settlement_month BETWEEN 1 AND 12),
              orders_count          INTEGER NOT NULL,
              orders_total_sum      NUMERIC(14,2) NOT NULL,
              rate_avg              NUMERIC(5,3)  NOT NULL,
              order_processing_fee  NUMERIC(14,2) NOT NULL,
              courier_order_sum     NUMERIC(14,2) NOT NULL,
              courier_tips_sum      NUMERIC(14,2) NOT NULL,
              courier_reward_sum    NUMERIC(14,2) NOT NULL,
              created_at            TIMESTAMP  NOT NULL DEFAULT NOW(),
              CONSTRAINT dm_courier_ledger_uq UNIQUE (courier_id, settlement_year, settlement_month)
            );

            CREATE TABLE IF NOT EXISTS cdm.srv_wf_settings (
              id                 SERIAL  PRIMARY KEY,
              workflow_key       VARCHAR NOT NULL UNIQUE,
              workflow_settings  JSON    NOT NULL
            );
            """
        )

        with pg.get_conn() as conn, conn.cursor() as cur:
            cur.execute("SELECT date_trunc('month', now()) - interval '1 month'")
            prev_from = cur.fetchone()[0]
            cur.execute("SELECT date_trunc('month', now())")
            prev_to = cur.fetchone()[0]

            cur.execute(
                """
                SELECT COUNT(*) FROM dds.fct_deliveries
                WHERE order_ts >= %s AND order_ts < %s
                """,
                (prev_from, prev_to),
            )
            cnt_prev = cur.fetchone()[0]

            if cnt_prev and cnt_prev > 0:
                from_dt, to_dt = prev_from, prev_to
            else:
                cur.execute("SELECT date_trunc('month', max(order_ts)) FROM dds.fct_deliveries")
                last_month = cur.fetchone()[0]
                if last_month is None:
                    return 0
                cur.execute("SELECT %s + interval '1 month'", (last_month,))
                from_dt, to_dt = last_month, cur.fetchone()[0]

            cur.execute(
                """
                DELETE FROM cdm.dm_courier_ledger
                WHERE settlement_year  = EXTRACT(YEAR  FROM %s)::int
                  AND settlement_month = EXTRACT(MONTH FROM %s)::int
                """,
                (from_dt, from_dt),
            )

            cur.execute(
                f"""
                WITH period AS (
                  SELECT %(from_dt)s::timestamp AS from_dt,
                         %(to_dt)s::timestamp   AS to_dt
                ),
                orders_in_period AS (
                  SELECT fd.order_id, fd.courier_id, fd.order_ts, fd.delivery_ts, fd.rate, COALESCE(fd.tip_sum,0) AS tip_sum
                  FROM dds.fct_deliveries fd
                  JOIN period p ON fd.order_ts >= p.from_dt AND fd.order_ts < p.to_dt
                ),
                last_delivery_per_order AS (
                  SELECT DISTINCT ON (oip.order_id)
                         oip.order_id, oip.courier_id, oip.rate, oip.tip_sum, oip.delivery_ts
                  FROM orders_in_period oip
                  ORDER BY oip.order_id, oip.delivery_ts DESC NULLS LAST
                ),
                order_sums AS (
                  SELECT fps.order_id, COALESCE(SUM(fps.total_sum),0)::numeric(14,2) AS order_total_sum
                  FROM dds.fct_product_sales fps
                  GROUP BY fps.order_id
                ),
                per_order AS (
                  SELECT
                    ldo.courier_id,
                    ldo.rate,
                    ldo.tip_sum,
                    ldo.order_id AS order_id,
                    COALESCE(os.order_total_sum, 0)::numeric(14,2) AS order_total_sum
                  FROM last_delivery_per_order ldo
                  LEFT JOIN order_sums os ON os.order_id = ldo.order_id
                ),
                rates AS (
                  SELECT courier_id, AVG(rate)::numeric(5,3) AS rate_avg
                  FROM per_order
                  WHERE rate IS NOT NULL
                  GROUP BY courier_id
                ),
                percent_table AS (
                  SELECT r.courier_id, r.rate_avg,
                         CASE WHEN r.rate_avg < 4   THEN 0.05
                              WHEN r.rate_avg < 4.5 THEN 0.07
                              WHEN r.rate_avg < 4.9 THEN 0.08
                              ELSE 0.10 END AS pct,
                         CASE WHEN r.rate_avg < 4   THEN 100
                              WHEN r.rate_avg < 4.5 THEN 150
                              WHEN r.rate_avg < 4.9 THEN 175
                              ELSE 200 END AS min_pay
                  FROM rates r
                ),
                per_order_pay AS (
                  SELECT p.courier_id,
                         GREATEST(pt.pct * p.order_total_sum, pt.min_pay)::numeric(14,2) AS pay,
                         p.order_total_sum,
                         p.tip_sum
                  FROM per_order p
                  JOIN percent_table pt USING (courier_id)
                ),
                agg AS (
                  SELECT
                    c_current.courier_id::text                      AS courier_src_id,
                    c_current.courier_name                          AS courier_name,
                    COUNT(*)                                        AS orders_count,
                    SUM(pop.order_total_sum)::numeric(14,2)         AS orders_total_sum,
                    COALESCE(pt.rate_avg, 0)::numeric(5,3)          AS rate_avg,
                    SUM(pop.pay)::numeric(14,2)                     AS courier_order_sum,
                    SUM(pop.tip_sum)::numeric(14,2)                 AS courier_tips_sum
                  FROM per_order_pay pop
                  JOIN dds.dm_couriers     c_ver
                    ON c_ver.id = pop.courier_id
                  JOIN dds.dm_couriers     c_current
                    ON c_current.courier_id = c_ver.courier_id
                   AND c_current.active_to  = %(far_future)s::timestamp
                  LEFT JOIN percent_table   pt
                    ON pt.courier_id = c_ver.id
                  GROUP BY
                    c_current.courier_id, c_current.courier_name, pt.rate_avg
                )
                INSERT INTO cdm.dm_courier_ledger
                  (courier_id, courier_name, settlement_year, settlement_month,
                   orders_count, orders_total_sum, rate_avg, order_processing_fee,
                   courier_order_sum, courier_tips_sum, courier_reward_sum)
                SELECT a.courier_src_id,
                       a.courier_name,
                       EXTRACT(YEAR  FROM p.from_dt)::int  AS settlement_year,
                       EXTRACT(MONTH FROM p.from_dt)::int  AS settlement_month,
                       a.orders_count,
                       a.orders_total_sum,
                       COALESCE(a.rate_avg, 0)::numeric(5,3)                 AS rate_avg,
                       ROUND(a.orders_total_sum * 0.25, 2)                   AS order_processing_fee,
                       a.courier_order_sum,
                       a.courier_tips_sum,
                       a.courier_order_sum + ROUND(a.courier_tips_sum * 0.95, 2) AS courier_reward_sum
                FROM agg a CROSS JOIN period p
                ON CONFLICT (courier_id, settlement_year, settlement_month) DO UPDATE
                  SET courier_name          = EXCLUDED.courier_name,
                      orders_count          = EXCLUDED.orders_count,
                      orders_total_sum      = EXCLUDED.orders_total_sum,
                      rate_avg              = EXCLUDED.rate_avg,
                      order_processing_fee  = EXCLUDED.order_processing_fee,
                      courier_order_sum     = EXCLUDED.courier_order_sum,
                      courier_tips_sum      = EXCLUDED.courier_tips_sum,
                      courier_reward_sum    = EXCLUDED.courier_reward_sum,
                      created_at            = NOW()
                """,
                {"from_dt": from_dt, "to_dt": to_dt, "far_future": FAR_FUTURE},
            )

            cur.execute(
                """
                INSERT INTO cdm.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%s, %s::json)
                ON CONFLICT (workflow_key) DO UPDATE
                  SET workflow_settings = EXCLUDED.workflow_settings
                """,
                (
                    WF_KEY,
                    json.dumps(
                        {
                            "last_settlement_period": str(from_dt.date().replace(day=1))
                        }
                    ),
                ),
            )
            conn.commit()

        return 1

    build_dm_courier_ledger_prev_month()


cdm_courier_ledger_dag = cdm_courier_ledger()
