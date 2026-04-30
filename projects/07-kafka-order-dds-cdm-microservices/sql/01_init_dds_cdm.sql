CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS cdm;


CREATE TABLE IF NOT EXISTS dds.users (
    user_id        uuid PRIMARY KEY,
    user_name      text,
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dds.restaurants (
    restaurant_id   uuid PRIMARY KEY,
    restaurant_name text,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dds.products (
    product_id     uuid PRIMARY KEY,
    product_name   text NOT NULL,
    restaurant_id  uuid NOT NULL REFERENCES dds.restaurants(restaurant_id),
    price          numeric(14,2),
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dds.orders (
    order_id        uuid PRIMARY KEY,
    order_ts        timestamptz NOT NULL,
    order_status    text NOT NULL,
    user_id         uuid NOT NULL REFERENCES dds.users(user_id),
    restaurant_id   uuid NOT NULL REFERENCES dds.restaurants(restaurant_id),
    total_sum       numeric(14,2) NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dds_orders_ts ON dds.orders(order_ts);
CREATE INDEX IF NOT EXISTS idx_dds_orders_restaurant ON dds.orders(restaurant_id);
CREATE INDEX IF NOT EXISTS idx_dds_orders_user ON dds.orders(user_id);

CREATE TABLE IF NOT EXISTS dds.order_items (
    order_id    uuid NOT NULL REFERENCES dds.orders(order_id),
    product_id  uuid NOT NULL REFERENCES dds.products(product_id),
    qty         integer NOT NULL CHECK (qty > 0),
    price       numeric(14,2) NOT NULL,
    PRIMARY KEY (order_id, product_id)
);

CREATE TABLE IF NOT EXISTS cdm.restaurant_revenue_daily (
    report_date      date NOT NULL,
    restaurant_id    uuid NOT NULL,
    restaurant_name  text,
    orders_cnt       integer NOT NULL,
    revenue_sum      numeric(14,2) NOT NULL,
    PRIMARY KEY (report_date, restaurant_id)
);

CREATE TABLE IF NOT EXISTS cdm.user_revenue_daily (
    report_date    date NOT NULL,
    user_id        uuid NOT NULL,
    user_name      text,
    orders_cnt     integer NOT NULL,
    revenue_sum    numeric(14,2) NOT NULL,
    PRIMARY KEY (report_date, user_id)
);
