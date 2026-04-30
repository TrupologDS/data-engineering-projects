from psycopg import Connection
from lib.pg import PgConnect
from cdm_loader.models import DdsOrderEvent


class CdmRepository:
    def __init__(self, db: PgConnect) -> None:
        self._db = db

    def apply_event(self, conn: Connection, ev: DdsOrderEvent) -> None:
        cur = conn.cursor()

        payload = ev.model_dump() if hasattr(ev, "model_dump") else ev.dict()

        cur.execute(
            """
            INSERT INTO cdm.order_facts(
              order_id, report_date, order_ts, order_status,
              user_id, user_name,
              restaurant_id, restaurant_name,
              total_sum, updated_at
            )
            VALUES (%(order_id)s, %(report_date)s, %(order_ts)s, %(order_status)s,
                    %(user_id)s, %(user_name)s,
                    %(restaurant_id)s, %(restaurant_name)s,
                    %(total_sum)s, now())
            ON CONFLICT (order_id) DO UPDATE
              SET report_date = EXCLUDED.report_date,
                  order_ts = EXCLUDED.order_ts,
                  order_status = EXCLUDED.order_status,
                  user_id = EXCLUDED.user_id,
                  user_name = EXCLUDED.user_name,
                  restaurant_id = EXCLUDED.restaurant_id,
                  restaurant_name = EXCLUDED.restaurant_name,
                  total_sum = EXCLUDED.total_sum,
                  updated_at = now();
            """,
            payload,
        )

        cur.execute(
            """
            SELECT
              COUNT(*) FILTER (WHERE order_status = 'CLOSED') AS orders_cnt,
              COALESCE(SUM(total_sum) FILTER (WHERE order_status = 'CLOSED'), 0) AS revenue_sum
            FROM cdm.order_facts
            WHERE report_date = %s AND restaurant_id = %s;
            """,
            (ev.report_date, ev.restaurant_id),
        )
        orders_cnt, revenue_sum = cur.fetchone()

        cur.execute(
            """
            INSERT INTO cdm.restaurant_revenue_daily(report_date, restaurant_id, restaurant_name, orders_cnt, revenue_sum)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (report_date, restaurant_id) DO UPDATE
              SET restaurant_name = EXCLUDED.restaurant_name,
                  orders_cnt = EXCLUDED.orders_cnt,
                  revenue_sum = EXCLUDED.revenue_sum;
            """,
            (ev.report_date, ev.restaurant_id, ev.restaurant_name, orders_cnt, revenue_sum),
        )

        cur.execute(
            """
            SELECT
              COUNT(*) FILTER (WHERE order_status = 'CLOSED') AS orders_cnt,
              COALESCE(SUM(total_sum) FILTER (WHERE order_status = 'CLOSED'), 0) AS revenue_sum
            FROM cdm.order_facts
            WHERE report_date = %s AND user_id = %s;
            """,
            (ev.report_date, ev.user_id),
        )
        u_orders_cnt, u_revenue_sum = cur.fetchone()

        cur.execute(
            """
            INSERT INTO cdm.user_revenue_daily(report_date, user_id, user_name, orders_cnt, revenue_sum)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (report_date, user_id) DO UPDATE
              SET user_name = EXCLUDED.user_name,
                  orders_cnt = EXCLUDED.orders_cnt,
                  revenue_sum = EXCLUDED.revenue_sum;
            """,
            (ev.report_date, ev.user_id, ev.user_name, u_orders_cnt, u_revenue_sum),
        )
