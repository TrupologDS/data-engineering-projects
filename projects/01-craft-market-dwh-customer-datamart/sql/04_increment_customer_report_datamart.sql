BEGIN;

WITH
dwh_delta AS (
    SELECT
        cu.customer_id,
        cu.customer_name,
        cu.customer_address,
        cu.customer_birthday,
        cu.customer_email,
        fo.order_id,
        fo.order_created_date,
        fo.order_completion_date,
        (fo.order_completion_date - fo.order_created_date) AS diff_order_days,
        fo.order_status,
        dp.product_id,
        dp.product_type,
        dp.product_price,
        cr.craftsman_id,
        TO_CHAR(fo.order_created_date, 'yyyy-mm') AS report_period,
        fo.load_dttm      AS f_load_dttm,
        cu.load_dttm      AS customer_load_dttm,
        dp.load_dttm      AS product_load_dttm,
        cr.load_dttm      AS craftsman_load_dttm,
        dm.customer_id    AS exist_customer_id,
        dm.report_period  AS exist_report_period
    FROM dwh.f_order fo
    JOIN dwh.d_customer  cu ON fo.customer_id  = cu.customer_id
    JOIN dwh.d_product   dp ON fo.product_id   = dp.product_id
    JOIN dwh.d_craftsman cr ON fo.craftsman_id = cr.craftsman_id
    LEFT JOIN dwh.customer_report_datamart dm
      ON dm.customer_id = cu.customer_id
     AND dm.report_period = TO_CHAR(fo.order_created_date, 'yyyy-mm')
    WHERE
          (fo.load_dttm > (SELECT COALESCE(MAX(load_dttm),'1900-01-01'::timestamp) FROM dwh.load_dates_customer_report_datamart))
       OR (cu.load_dttm > (SELECT COALESCE(MAX(load_dttm),'1900-01-01'::timestamp) FROM dwh.load_dates_customer_report_datamart))
       OR (dp.load_dttm > (SELECT COALESCE(MAX(load_dttm),'1900-01-01'::timestamp) FROM dwh.load_dates_customer_report_datamart))
       OR (cr.load_dttm > (SELECT COALESCE(MAX(load_dttm),'1900-01-01'::timestamp) FROM dwh.load_dates_customer_report_datamart))
),

main_ins AS (
    SELECT
        dd.customer_id,
        dd.customer_name,
        dd.customer_address,
        dd.customer_birthday,
        dd.customer_email,
        dd.report_period,
        SUM(dd.product_price)                                             AS customer_money,
        ROUND(SUM(dd.product_price) * 0.1)::BIGINT                        AS platform_money,
        COUNT(dd.order_id)                                                AS count_order,
        AVG(dd.product_price)                                             AS avg_price_order,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY dd.diff_order_days)   AS median_time_order_completed,
        SUM(CASE WHEN dd.order_status = 'created'     THEN 1 ELSE 0 END)  AS count_order_created,
        SUM(CASE WHEN dd.order_status = 'in progress' THEN 1 ELSE 0 END)  AS count_order_in_progress,
        SUM(CASE WHEN dd.order_status = 'delivery'    THEN 1 ELSE 0 END)  AS count_order_delivery,
        SUM(CASE WHEN dd.order_status = 'done'        THEN 1 ELSE 0 END)  AS count_order_done,
        SUM(CASE WHEN dd.order_status <> 'done'       THEN 1 ELSE 0 END)  AS count_order_not_done
    FROM dwh_delta dd
    WHERE dd.exist_customer_id IS NULL
    GROUP BY dd.customer_id, dd.customer_name, dd.customer_address, dd.customer_birthday, dd.customer_email, dd.report_period
),
cat_rank_ins AS (
    SELECT
        dd.customer_id,
        dd.report_period,
        dd.product_type,
        COUNT(dd.product_id) AS cnt,
        ROW_NUMBER() OVER (
            PARTITION BY dd.customer_id, dd.report_period
            ORDER BY COUNT(dd.product_id) DESC, dd.product_type
        ) AS rn
    FROM dwh_delta dd
    WHERE dd.exist_customer_id IS NULL
    GROUP BY dd.customer_id, dd.report_period, dd.product_type
),
craft_rank_ins AS (
    SELECT
        dd.customer_id,
        dd.report_period,
        dd.craftsman_id,
        COUNT(dd.order_id) AS cnt,
        ROW_NUMBER() OVER (
            PARTITION BY dd.customer_id, dd.report_period
            ORDER BY COUNT(dd.order_id) DESC, dd.craftsman_id
        ) AS rn
    FROM dwh_delta dd
    WHERE dd.exist_customer_id IS NULL
    GROUP BY dd.customer_id, dd.report_period, dd.craftsman_id
),
dwh_delta_insert_result AS (
    SELECT
        m.customer_id,
        m.customer_name,
        m.customer_address,
        m.customer_birthday,
        m.customer_email,
        m.customer_money,
        m.platform_money,
        m.count_order,
        m.avg_price_order,
        m.median_time_order_completed,
        c.product_type  AS top_product_category,
        cr.craftsman_id AS top_craftsman_id,
        m.count_order_created,
        m.count_order_in_progress,
        m.count_order_delivery,
        m.count_order_done,
        m.count_order_not_done,
        m.report_period
    FROM main_ins m
    JOIN cat_rank_ins   c  ON c.customer_id = m.customer_id AND c.report_period = m.report_period AND c.rn = 1
    JOIN craft_rank_ins cr ON cr.customer_id = m.customer_id AND cr.report_period = m.report_period AND cr.rn = 1
),

upd_scope AS (
    SELECT DISTINCT dd.customer_id, dd.report_period
    FROM dwh_delta dd
    WHERE dd.exist_customer_id IS NOT NULL
),

full_upd AS (
    SELECT
        cu.customer_id,
        cu.customer_name,
        cu.customer_address,
        cu.customer_birthday,
        cu.customer_email,
        TO_CHAR(fo.order_created_date, 'yyyy-mm') AS report_period,
        dp.product_id,
        dp.product_type,
        dp.product_price,
        cr.craftsman_id,
        fo.order_id,
        fo.order_status,
        (fo.order_completion_date - fo.order_created_date) AS diff_order_days
    FROM dwh.f_order fo
    JOIN dwh.d_customer  cu ON cu.customer_id  = fo.customer_id
    JOIN dwh.d_product   dp ON dp.product_id   = fo.product_id
    JOIN dwh.d_craftsman cr ON cr.craftsman_id = fo.craftsman_id
    JOIN upd_scope us
      ON us.customer_id   = cu.customer_id
     AND us.report_period = TO_CHAR(fo.order_created_date, 'yyyy-mm')
),

main_upd AS (
    SELECT
        fu.customer_id,
        fu.customer_name,
        fu.customer_address,
        fu.customer_birthday,
        fu.customer_email,
        fu.report_period,
        SUM(fu.product_price)                                             AS customer_money,
        ROUND(SUM(fu.product_price) * 0.1)::BIGINT                        AS platform_money,
        COUNT(fu.order_id)                                                AS count_order,
        AVG(fu.product_price)                                             AS avg_price_order,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY fu.diff_order_days)   AS median_time_order_completed,
        SUM(CASE WHEN fu.order_status = 'created'     THEN 1 ELSE 0 END)  AS count_order_created,
        SUM(CASE WHEN fu.order_status = 'in progress' THEN 1 ELSE 0 END)  AS count_order_in_progress,
        SUM(CASE WHEN fu.order_status = 'delivery'    THEN 1 ELSE 0 END)  AS count_order_delivery,
        SUM(CASE WHEN fu.order_status = 'done'        THEN 1 ELSE 0 END)  AS count_order_done,
        SUM(CASE WHEN fu.order_status <> 'done'       THEN 1 ELSE 0 END)  AS count_order_not_done
    FROM full_upd fu
    GROUP BY fu.customer_id, fu.customer_name, fu.customer_address, fu.customer_birthday, fu.customer_email, fu.report_period
),

cat_rank_upd AS (
    SELECT
        fu.customer_id,
        fu.report_period,
        fu.product_type,
        COUNT(fu.product_id) AS cnt,
        ROW_NUMBER() OVER (
            PARTITION BY fu.customer_id, fu.report_period
            ORDER BY COUNT(fu.product_id) DESC, fu.product_type
        ) AS rn
    FROM full_upd fu
    GROUP BY fu.customer_id, fu.report_period, fu.product_type
),

craft_rank_upd AS (
    SELECT
        fu.customer_id,
        fu.report_period,
        fu.craftsman_id,
        COUNT(fu.order_id) AS cnt,
        ROW_NUMBER() OVER (
            PARTITION BY fu.customer_id, fu.report_period
            ORDER BY COUNT(fu.order_id) DESC, fu.craftsman_id
        ) AS rn
    FROM full_upd fu
    GROUP BY fu.customer_id, fu.report_period, fu.craftsman_id
),

dwh_delta_update_result AS (
    SELECT
        m.customer_id,
        m.customer_name,
        m.customer_address,
        m.customer_birthday,
        m.customer_email,
        m.customer_money,
        m.platform_money,
        m.count_order,
        m.avg_price_order,
        m.median_time_order_completed,
        c.product_type  AS top_product_category,
        cr.craftsman_id AS top_craftsman_id,
        m.count_order_created,
        m.count_order_in_progress,
        m.count_order_delivery,
        m.count_order_done,
        m.count_order_not_done,
        m.report_period
    FROM main_upd m
    JOIN cat_rank_upd   c  ON c.customer_id = m.customer_id AND c.report_period = m.report_period AND c.rn = 1
    JOIN craft_rank_upd cr ON cr.customer_id = m.customer_id AND cr.report_period = m.report_period AND cr.rn = 1
),

insert_delta AS (
    INSERT INTO dwh.customer_report_datamart (
        customer_id,
        customer_name,
        customer_address,
        customer_birthday,
        customer_email,
        customer_money,
        platform_money,
        count_order,
        avg_price_order,
        median_time_order_completed,
        top_product_category,
        top_craftsman_id,
        count_order_created,
        count_order_in_progress,
        count_order_delivery,
        count_order_done,
        count_order_not_done,
        report_period
    )
    SELECT
        customer_id,
        customer_name,
        customer_address,
        customer_birthday,
        customer_email,
        customer_money,
        platform_money,
        count_order,
        avg_price_order,
        median_time_order_completed,
        top_product_category,
        top_craftsman_id,
        count_order_created,
        count_order_in_progress,
        count_order_delivery,
        count_order_done,
        count_order_not_done,
        report_period
    FROM dwh_delta_insert_result
),

update_delta AS (
    UPDATE dwh.customer_report_datamart d
       SET customer_name               = u.customer_name,
           customer_address            = u.customer_address,
           customer_birthday           = u.customer_birthday,
           customer_email              = u.customer_email,
           customer_money              = u.customer_money,
           platform_money              = u.platform_money,
           count_order                 = u.count_order,
           avg_price_order             = u.avg_price_order,
           median_time_order_completed = u.median_time_order_completed,
           top_product_category        = u.top_product_category,
           top_craftsman_id            = u.top_craftsman_id,
           count_order_created         = u.count_order_created,
           count_order_in_progress     = u.count_order_in_progress,
           count_order_delivery        = u.count_order_delivery,
           count_order_done            = u.count_order_done,
           count_order_not_done        = u.count_order_not_done,
           report_period               = u.report_period
      FROM dwh_delta_update_result u
     WHERE d.customer_id   = u.customer_id
       AND d.report_period = u.report_period
),

insert_load_date AS (
    INSERT INTO dwh.load_dates_customer_report_datamart (load_dttm)
    SELECT GREATEST(
               COALESCE(MAX(f_load_dttm), NOW()),
               COALESCE(MAX(customer_load_dttm), NOW()),
               COALESCE(MAX(product_load_dttm), NOW()),
               COALESCE(MAX(craftsman_load_dttm), NOW())
           )
    FROM dwh_delta
    WHERE EXISTS (SELECT 1 FROM dwh_delta)
)

SELECT 'increment customer datamart';

COMMIT;

ANALYZE dwh.customer_report_datamart;
