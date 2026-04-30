BEGIN;

CREATE INDEX IF NOT EXISTS ix_d_customer_name_email
    ON dwh.d_customer (customer_name, customer_email);

CREATE INDEX IF NOT EXISTS ix_d_craftsman_name_email
    ON dwh.d_craftsman (craftsman_name, craftsman_email);

CREATE INDEX IF NOT EXISTS ix_d_product_name_desc_price
    ON dwh.d_product (product_name, product_description, product_price);

CREATE INDEX IF NOT EXISTS ix_f_order_key
    ON dwh.f_order (product_id, craftsman_id, customer_id, order_created_date);

COMMIT;
