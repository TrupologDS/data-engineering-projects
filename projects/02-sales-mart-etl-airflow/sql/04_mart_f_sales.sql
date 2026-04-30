
DELETE FROM mart.f_sales f
USING mart.d_calendar dc
WHERE f.date_id = dc.date_id
  AND dc.date_actual = '{{ ds }}'::date;

INSERT INTO mart.f_sales (
    date_id, item_id, customer_id, city_id,
    quantity, payment_amount, status
)
SELECT
    dc.date_id,
    uol.item_id,
    uol.customer_id,
    uol.city_id,
    CASE WHEN lower(COALESCE(uol.status, 'shipped')) = 'refunded'
         THEN -ABS(uol.quantity)::bigint
         ELSE  ABS(uol.quantity)::bigint
    END                                           AS quantity,
    CASE WHEN lower(COALESCE(uol.status, 'shipped')) = 'refunded'
         THEN -ABS(uol.payment_amount)::numeric
         ELSE  ABS(uol.payment_amount)::numeric
    END                                           AS payment_amount,
    lower(COALESCE(uol.status, 'shipped'))        AS status
FROM staging.user_order_log uol
LEFT JOIN mart.d_calendar AS dc
  ON uol.date_time::date = dc.date_actual
WHERE uol.date_time::date = '{{ ds }}'::date;