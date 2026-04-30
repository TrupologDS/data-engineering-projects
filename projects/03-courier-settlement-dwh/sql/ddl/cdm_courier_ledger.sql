CREATE SCHEMA IF NOT EXISTS cdm;

CREATE TABLE IF NOT EXISTS cdm.dm_courier_ledger (
  id                    SERIAL         PRIMARY KEY,
  courier_id            VARCHAR        NOT NULL,
  courier_name          VARCHAR        NOT NULL,
  settlement_year       SMALLINT       NOT NULL,
  settlement_month      SMALLINT       NOT NULL CHECK (settlement_month BETWEEN 1 AND 12),
  orders_count          INTEGER        NOT NULL,
  orders_total_sum      NUMERIC(14,2)  NOT NULL,
  rate_avg              NUMERIC(5,3)   NOT NULL,
  order_processing_fee  NUMERIC(14,2)  NOT NULL,
  courier_order_sum     NUMERIC(14,2)  NOT NULL,
  courier_tips_sum      NUMERIC(14,2)  NOT NULL,
  courier_reward_sum    NUMERIC(14,2)  NOT NULL,
  created_at            TIMESTAMP      NOT NULL DEFAULT NOW(),
  CONSTRAINT dm_courier_ledger_uq UNIQUE (courier_id, settlement_year, settlement_month)
);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes WHERE schemaname='cdm' AND indexname='ix_courier_ledger_period'
  ) THEN
    CREATE INDEX ix_courier_ledger_period ON cdm.dm_courier_ledger (settlement_year, settlement_month);
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_indexes WHERE schemaname='cdm' AND indexname='ix_courier_ledger_courier'
  ) THEN
    CREATE INDEX ix_courier_ledger_courier ON cdm.dm_courier_ledger (courier_id);
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS cdm.srv_wf_settings (
  id                 SERIAL  PRIMARY KEY,
  workflow_key       VARCHAR NOT NULL UNIQUE,
  workflow_settings  JSON    NOT NULL
);
