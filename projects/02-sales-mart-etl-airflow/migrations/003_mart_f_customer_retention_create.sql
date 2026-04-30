CREATE TABLE IF NOT EXISTS mart.f_customer_retention (
    new_customers_count          integer      NOT NULL,
    returning_customers_count    integer      NOT NULL,
    refunded_customer_count      integer      NOT NULL,
    period_name                  text         NOT NULL DEFAULT 'weekly',
    period_id                    integer      NOT NULL,   
    item_id                      integer      NOT NULL,
    new_customers_revenue        numeric(18,2) NOT NULL,
    returning_customers_revenue  numeric(18,2) NOT NULL,
    customers_refunded           integer      NOT NULL,
    CONSTRAINT f_customer_retention_pk PRIMARY KEY (period_name, period_id, item_id)
);