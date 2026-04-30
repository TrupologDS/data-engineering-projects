CREATE SCHEMA IF NOT EXISTS dds;

CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
    id                 SERIAL  PRIMARY KEY,
    workflow_key       VARCHAR NOT NULL UNIQUE,
    workflow_settings  JSON    NOT NULL
);

CREATE TABLE IF NOT EXISTS dds.dm_couriers (
    id            SERIAL     PRIMARY KEY,
    courier_id    VARCHAR    NOT NULL,
    courier_name  VARCHAR    NOT NULL,
    active_from   TIMESTAMP  NOT NULL,
    active_to     TIMESTAMP  NOT NULL
);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes WHERE schemaname='dds' AND indexname='dm_couriers_active_idx'
  ) THEN
    CREATE INDEX dm_couriers_active_idx ON dds.dm_couriers (courier_id, active_to);
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS dds.fct_deliveries (
    id           SERIAL         PRIMARY KEY,
    delivery_id  VARCHAR        NOT NULL,
    order_id     INTEGER        NOT NULL,
    courier_id   INTEGER        NOT NULL,
    order_ts     TIMESTAMP      NOT NULL,
    delivery_ts  TIMESTAMP,
    rate         INTEGER,
    tip_sum      NUMERIC(14,2)  DEFAULT 0,
    address      TEXT,
    CONSTRAINT fct_deliveries_delivery_id_uindex UNIQUE (delivery_id)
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

  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes WHERE schemaname='dds' AND indexname='fct_deliveries_orderts_idx'
  ) THEN
    CREATE INDEX fct_deliveries_orderts_idx ON dds.fct_deliveries(order_ts);
  END IF;
END $$;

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
