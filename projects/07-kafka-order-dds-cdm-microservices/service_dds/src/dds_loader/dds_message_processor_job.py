from datetime import datetime
from logging import Logger

from app_config import AppConfig
from dds_loader.models import StgOrder
from dds_loader.repository import DdsRepository


class DdsMessageProcessor:
    def __init__(self, logger: Logger) -> None:
        self._logger = logger
        self._batch_size = 30

        self._config = AppConfig()
        self._consumer = self._config.kafka_consumer()
        self._producer = self._config.kafka_producer()
        self._db = self._config.pg_warehouse_db()
        self._repo = DdsRepository(self._db)

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: START")

        processed = 0
        for _ in range(self._batch_size):
            msg = self._consumer.consume(timeout=3.0)
            if msg is None:
                break

            try:
                order = StgOrder(**msg)
            except Exception:
                self._logger.exception("Bad message (skip): %s", msg)
                try:
                    self._consumer.commit()
                except Exception:
                    pass
                continue

            try:
                with self._db.connection() as conn:
                    total_sum = self._repo.upsert_order(conn, order)

                out_event = {
                    "order_id": str(order.order_id),
                    "order_ts": order.order_ts.isoformat(),
                    "report_date": order.order_ts.date().isoformat(),
                    "order_status": str(order.order_status),
                    "user_id": str(order.user.id),
                    "user_name": order.user.name,
                    "restaurant_id": str(order.restaurant.id),
                    "restaurant_name": order.restaurant.name,
                    "total_sum": str(total_sum),
                }

                self._producer.produce(out_event)
                self._consumer.commit()
                processed += 1
            except Exception:
                self._logger.exception("Failed to process message: %s", msg)
                break

        self._logger.info(f"{datetime.utcnow()}: FINISH (processed={processed})")
