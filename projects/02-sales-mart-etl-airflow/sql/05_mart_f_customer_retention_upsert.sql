
WITH params AS (
    SELECT (EXTRACT(isoyear FROM '{{ ds }}'::date)::int * 100
          + EXTRACT(week    FROM '{{ ds }}'::date)::int) AS period_id
)
DELETE FROM mart.f_customer_retention fcr
USING params p
WHERE fcr.period_name = 'weekly'
  AND fcr.period_id   = p.period_id;

WITH params AS (
    SELECT (EXTRACT(isoyear FROM '{{ ds }}'::date)::int * 100
          + EXTRACT(week    FROM '{{ ds }}'::date)::int) AS period_id
),
week_rows AS (
    SELECT
        f.customer_id,
        f.item_id,
        lower(coalesce(f.status, 'shipped')) AS status,
        f.payment_amount,
        (EXTRACT(isoyear FROM cal.date_actual)::int * 100
         + EXTRACT(week FROM cal.date_actual)::int) AS period_id
    FROM mart.f_sales f
    JOIN mart.d_calendar cal ON cal.date_id = f.date_id
    JOIN params p ON (EXTRACT(isoyear FROM cal.date_actual)::int * 100
                      + EXTRACT(week FROM cal.date_actual)::int) = p.period_id
),
per_customer_counts AS (
    SELECT
        customer_id, item_id, period_id,
        COUNT(*) FILTER (WHERE status = 'shipped') AS shipped_orders
    FROM week_rows
    GROUP BY 1,2,3
),
labels AS (
    SELECT
        customer_id, item_id, period_id,
        CASE
            WHEN shipped_orders = 1 THEN 'new'
            WHEN shipped_orders > 1 THEN 'returning'
            ELSE 'none'
        END AS cohort
    FROM per_customer_counts
),
aggregated AS (
    SELECT
        wr.item_id,
        wr.period_id,
        COUNT(DISTINCT wr.customer_id)
            FILTER (WHERE l.cohort = 'new')                     AS new_customers_count,
        COUNT(DISTINCT wr.customer_id)
            FILTER (WHERE l.cohort = 'returning')               AS returning_customers_count,
        COUNT(DISTINCT wr.customer_id)
            FILTER (WHERE wr.status = 'refunded')               AS refunded_customer_count,

        COALESCE(SUM(wr.payment_amount)
            FILTER (WHERE l.cohort = 'new'), 0)                 AS new_customers_revenue,
        COALESCE(SUM(wr.payment_amount)
            FILTER (WHERE l.cohort = 'returning'), 0)           AS returning_customers_revenue,

        COALESCE(SUM(CASE WHEN wr.status = 'refunded' THEN 1 ELSE 0 END), 0) AS customers_refunded
    FROM week_rows wr
    JOIN labels l USING (customer_id, item_id, period_id)
    GROUP BY wr.item_id, wr.period_id
)
INSERT INTO mart.f_customer_retention (
    new_customers_count,
    returning_customers_count,
    refunded_customer_count,
    period_name,
    period_id,
    item_id,
    new_customers_revenue,
    returning_customers_revenue,
    customers_refunded
)
SELECT
    a.new_customers_count,
    a.returning_customers_count,
    a.refunded_customer_count,
    'weekly' AS period_name,
    a.period_id,
    a.item_id,
    a.new_customers_revenue,
    a.returning_customers_revenue,
    a.customers_refunded
FROM aggregated a;