BEGIN;

DROP TABLE IF EXISTS tmp_sources;

CREATE TEMP TABLE tmp_sources AS
SELECT
    order_id,
    order_created_date,
    order_completion_date,
    order_status,
    craftsman_id,
    craftsman_name,
    craftsman_address,
    craftsman_birthday,
    craftsman_email,
    product_id,
    product_name,
    product_description,
    product_type,
    product_price::numeric(15,2) AS product_price,
    customer_id,
    customer_name,
    customer_address,
    customer_birthday,
    customer_email
FROM source1.craft_market_wide

UNION
SELECT
    t2.order_id,
    t2.order_created_date,
    t2.order_completion_date,
    t2.order_status,
    t1.craftsman_id,
    t1.craftsman_name,
    t1.craftsman_address,
    t1.craftsman_birthday,
    t1.craftsman_email,
    t1.product_id,
    t1.product_name,
    t1.product_description,
    t1.product_type,
    t1.product_price::numeric(15,2) AS product_price,
    t2.customer_id,
    t2.customer_name,
    t2.customer_address,
    t2.customer_birthday,
    t2.customer_email
FROM source2.craft_market_masters_products AS t1
JOIN source2.craft_market_orders_customers AS t2
  ON t2.product_id = t1.product_id
 AND t1.craftsman_id = t2.craftsman_id

UNION
SELECT
    t1.order_id,
    t1.order_created_date,
    t1.order_completion_date,
    t1.order_status,
    t2.craftsman_id,
    t2.craftsman_name,
    t2.craftsman_address,
    t2.craftsman_birthday,
    t2.craftsman_email,
    t1.product_id,
    t1.product_name,
    t1.product_description,
    t1.product_type,
    t1.product_price::numeric(15,2) AS product_price,
    t3.customer_id,
    t3.customer_name,
    t3.customer_address,
    t3.customer_birthday,
    t3.customer_email
FROM source3.craft_market_orders AS t1
JOIN source3.craft_market_craftsmans AS t2
  ON t1.craftsman_id = t2.craftsman_id
JOIN source3.craft_market_customers AS t3
  ON t1.customer_id = t3.customer_id

UNION
SELECT
    cpo.order_id,
    cpo.order_created_date,
    cpo.order_completion_date,
    cpo.order_status,
    cpo.craftsman_id,
    cpo.craftsman_name,
    cpo.craftsman_address,
    cpo.craftsman_birthday,
    cpo.craftsman_email,
    cpo.product_id,
    cpo.product_name,
    cpo.product_description,
    cpo.product_type,
    cpo.product_price::numeric(15,2) AS product_price,
    cust.customer_id,
    cust.customer_name,
    cust.customer_address,
    cust.customer_birthday,
    cust.customer_email
FROM external_source.craft_products_orders AS cpo
JOIN external_source.customers AS cust
  ON cust.customer_id = cpo.customer_id
;

ANALYZE tmp_sources;

MERGE INTO dwh.d_customer AS d
USING (
    SELECT DISTINCT
        customer_name,
        customer_address,
        customer_birthday,
        customer_email
    FROM tmp_sources
) AS s
ON  d.customer_name = s.customer_name
AND d.customer_email = s.customer_email
WHEN MATCHED THEN
  UPDATE SET
      customer_address = s.customer_address,
      customer_birthday = s.customer_birthday,
      load_dttm = current_timestamp
WHEN NOT MATCHED THEN
  INSERT (customer_name, customer_address, customer_birthday, customer_email, load_dttm)
  VALUES (s.customer_name, s.customer_address, s.customer_birthday, s.customer_email, current_timestamp);

ANALYZE dwh.d_customer;

MERGE INTO dwh.d_craftsman AS d
USING (
    SELECT DISTINCT
        craftsman_name,
        craftsman_address,
        craftsman_birthday,
        craftsman_email
    FROM tmp_sources
) AS s
ON  d.craftsman_name = s.craftsman_name
AND d.craftsman_email = s.craftsman_email
WHEN MATCHED THEN
  UPDATE SET
      craftsman_address  = s.craftsman_address,
      craftsman_birthday = s.craftsman_birthday,
      load_dttm          = current_timestamp
WHEN NOT MATCHED THEN
  INSERT (craftsman_name, craftsman_address, craftsman_birthday, craftsman_email, load_dttm)
  VALUES (s.craftsman_name, s.craftsman_address, s.craftsman_birthday, s.craftsman_email, current_timestamp);

ANALYZE dwh.d_craftsman;

MERGE INTO dwh.d_product AS d
USING (
    SELECT DISTINCT
        product_name,
        product_description,
        product_type,
        product_price
    FROM tmp_sources
) AS s
ON  d.product_name        = s.product_name
AND d.product_description = s.product_description
AND d.product_price       = s.product_price
WHEN MATCHED THEN
  UPDATE SET
      product_type = s.product_type,
      load_dttm    = current_timestamp
WHEN NOT MATCHED THEN
  INSERT (product_name, product_description, product_type, product_price, load_dttm)
  VALUES (s.product_name, s.product_description, s.product_type, s.product_price, current_timestamp);

ANALYZE dwh.d_product;

DROP TABLE IF EXISTS tmp_sources_fact;

CREATE TEMP TABLE tmp_sources_fact AS
SELECT
    dp.product_id,
    dc.craftsman_id,
    dcust.customer_id,
    s.order_created_date,
    s.order_completion_date,
    s.order_status
FROM tmp_sources AS s
JOIN dwh.d_craftsman AS dc
  ON dc.craftsman_name = s.craftsman_name
 AND dc.craftsman_email = s.craftsman_email
JOIN dwh.d_customer AS dcust
  ON dcust.customer_name = s.customer_name
 AND dcust.customer_email = s.customer_email
JOIN dwh.d_product AS dp
  ON dp.product_name        = s.product_name
 AND dp.product_description = s.product_description
 AND dp.product_price       = s.product_price;

ANALYZE tmp_sources_fact;

MERGE INTO dwh.f_order AS f
USING tmp_sources_fact AS t
ON  f.product_id         = t.product_id
AND f.craftsman_id       = t.craftsman_id
AND f.customer_id        = t.customer_id
AND f.order_created_date = t.order_created_date
WHEN MATCHED THEN
  UPDATE SET
      order_completion_date = t.order_completion_date,
      order_status          = t.order_status,
      load_dttm             = current_timestamp
WHEN NOT MATCHED THEN
  INSERT (product_id, craftsman_id, customer_id, order_created_date, order_completion_date, order_status, load_dttm)
  VALUES (t.product_id, t.craftsman_id, t.customer_id, t.order_created_date, t.order_completion_date, t.order_status, current_timestamp);

ANALYZE dwh.f_order;

COMMIT;
