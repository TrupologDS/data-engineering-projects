from datetime import datetime
from logging import Logger

from app_config import AppConfig
from cdm_loader.models import DdsOrderEvent
from cdm_loader.repository.cdm_repository import CdmRepository


class CdmMessageProcessor:
    def __init__(self, logger: Logger) -> None:
        self._logger = logger
        self._batch_size = 100

        self._config = AppConfig()
        self._consumer = self._config.kafka_consumer()
        self._db = self._config.pg_warehouse_db()
        self._repo = CdmRepository(self._db)

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: START")

        processed = 0
        for _ in range(self._batch_size):
            msg = self._consumer.consume(timeout=3.0)
            if msg is None:
                break

            try:
                ev = DdsOrderEvent(**msg)
            except Exception:
                self._logger.exception("Bad message (skip): %s", msg)
                try:
                    self._consumer.commit()
                except Exception:
                    pass
                continue

            try:
                with self._db.connection() as conn:
                    self._repo.apply_event(conn, ev)

                self._consumer.commit()
                processed += 1
            except Exception:
                self._logger.exception("Failed to process message: %s", msg)
                break

        self._logger.info(f"{datetime.utcnow()}: FINISH (processed={processed})")
