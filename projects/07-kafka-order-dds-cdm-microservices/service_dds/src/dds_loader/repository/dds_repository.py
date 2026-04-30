from decimal import Decimal
from psycopg import Connection

from lib.pg import PgConnect
from dds_loader.models import StgOrder


class DdsRepository:
    def __init__(self, db: PgConnect) -> None:
        self._db = db

    def upsert_order(self, conn: Connection, order: StgOrder) -> Decimal:
        cur = conn.cursor()
        total_sum = order.total_sum()

        cur.execute(
            """
            INSERT INTO dds.users(user_id, user_name)
            VALUES (%s, %s)
            ON CONFLICT (user_id) DO UPDATE
              SET user_name = EXCLUDED.user_name;
            """,
            (order.user.id, order.user.name),
        )

        cur.execute(
            """
            INSERT INTO dds.restaurants(restaurant_id, restaurant_name)
            VALUES (%s, %s)
            ON CONFLICT (restaurant_id) DO UPDATE
              SET restaurant_name = EXCLUDED.restaurant_name;
            """,
            (order.restaurant.id, order.restaurant.name),
        )

        for it in order.items:
            cur.execute(
                """
                INSERT INTO dds.products(product_id, product_name, restaurant_id, price)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (product_id) DO UPDATE
                  SET product_name = EXCLUDED.product_name,
                      restaurant_id = EXCLUDED.restaurant_id,
                      price = EXCLUDED.price;
                """,
                (it.product_id, it.product_name, order.restaurant.id, it.price),
            )

        cur.execute(
            """
            INSERT INTO dds.orders(order_id, order_ts, order_status, user_id, restaurant_id, total_sum, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (order_id) DO UPDATE
              SET order_ts = EXCLUDED.order_ts,
                  order_status = EXCLUDED.order_status,
                  user_id = EXCLUDED.user_id,
                  restaurant_id = EXCLUDED.restaurant_id,
                  total_sum = EXCLUDED.total_sum,
                  updated_at = now();
            """,
            (order.order_id, order.order_ts, order.order_status, order.user.id, order.restaurant.id, total_sum),
        )

        for it in order.items:
            cur.execute(
                """
                INSERT INTO dds.order_items(order_id, product_id, qty, price)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (order_id, product_id) DO UPDATE
                  SET qty = EXCLUDED.qty,
                      price = EXCLUDED.price;
                """,
                (order.order_id, it.product_id, it.qty, it.price),
            )

        return total_sum
