CREATE TABLE IF NOT EXISTS cdm.order_facts (
    order_id         uuid PRIMARY KEY,
    report_date      date NOT NULL,
    order_ts         timestamptz NOT NULL,
    order_status     text NOT NULL,
    user_id          uuid NOT NULL,
    user_name        text,
    restaurant_id    uuid NOT NULL,
    restaurant_name  text,
    total_sum        numeric(14,2) NOT NULL,
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_cdm_order_facts_date_rest
  ON cdm.order_facts(report_date, restaurant_id);

CREATE INDEX IF NOT EXISTS idx_cdm_order_facts_date_user
  ON cdm.order_facts(report_date, user_id);
