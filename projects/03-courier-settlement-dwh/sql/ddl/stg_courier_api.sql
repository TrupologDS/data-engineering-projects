CREATE SCHEMA IF NOT EXISTS stg;

CREATE TABLE IF NOT EXISTS stg.srv_wf_settings (
    id                 SERIAL  PRIMARY KEY,
    workflow_key       VARCHAR NOT NULL UNIQUE,
    workflow_settings  JSON    NOT NULL
);

CREATE TABLE IF NOT EXISTS stg.courier_api_couriers (
    id           SERIAL PRIMARY KEY,
    object_id    VARCHAR NOT NULL,
    object_value TEXT    NOT NULL,
    name         VARCHAR,
    load_ts      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
    CONSTRAINT courier_api_couriers_object_id_uindex UNIQUE (object_id)
);

CREATE TABLE IF NOT EXISTS stg.courier_api_restaurants (
    id           SERIAL PRIMARY KEY,
    object_id    VARCHAR NOT NULL,
    object_value TEXT    NOT NULL,
    name         VARCHAR,
    load_ts      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
    CONSTRAINT courier_api_restaurants_object_id_uindex UNIQUE (object_id)
);

CREATE TABLE IF NOT EXISTS stg.courier_api_deliveries (
    id           SERIAL PRIMARY KEY,
    object_id    VARCHAR NOT NULL,
    object_value TEXT    NOT NULL,
    order_id     VARCHAR,
    courier_id   VARCHAR,
    order_ts     TIMESTAMP WITHOUT TIME ZONE,
    delivery_ts  TIMESTAMP WITHOUT TIME ZONE,
    rate         INTEGER,
    tip_sum      NUMERIC(14,2),
    address      TEXT,
    load_ts      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
    CONSTRAINT courier_api_deliveries_object_id_uindex UNIQUE (object_id)
);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes WHERE schemaname='stg' AND indexname='ix_courier_api_deliveries_order_ts'
  ) THEN
    CREATE INDEX ix_courier_api_deliveries_order_ts ON stg.courier_api_deliveries(order_ts);
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes WHERE schemaname='stg' AND indexname='ix_courier_api_deliveries_order_id'
  ) THEN
    CREATE INDEX ix_courier_api_deliveries_order_id ON stg.courier_api_deliveries(order_id);
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes WHERE schemaname='stg' AND indexname='ix_courier_api_deliveries_courier_id'
  ) THEN
    CREATE INDEX ix_courier_api_deliveries_courier_id ON stg.courier_api_deliveries(courier_id);
  END IF;
END $$;
