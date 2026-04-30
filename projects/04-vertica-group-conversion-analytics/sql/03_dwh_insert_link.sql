SET SEARCH_PATH TO "ANALYTICS__DWH";

INSERT INTO l_user_group_activity
    (hk_l_user_group_activity, hk_user_id, hk_group_id, load_dt, load_src)
SELECT DISTINCT
       HASH(hu.hk_user_id, hg.hk_group_id)  AS hk_l_user_group_activity,
       hu.hk_user_id,
       hg.hk_group_id,
       NOW()                                 AS load_dt,
       's3'                                  AS load_src
FROM "ANALYTICS__STAGING".group_log gl
JOIN h_users  hu ON gl.user_id  = hu.user_id
JOIN h_groups hg ON gl.group_id = hg.group_id
WHERE HASH(hu.hk_user_id, hg.hk_group_id) NOT IN
      (SELECT hk_l_user_group_activity FROM l_user_group_activity)
;

SELECT COUNT(*) AS luga_rows FROM l_user_group_activity;

