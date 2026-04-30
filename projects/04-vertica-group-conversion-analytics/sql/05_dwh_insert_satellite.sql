SET SEARCH_PATH TO "ANALYTICS__DWH";

INSERT INTO s_auth_history
    (hk_l_user_group_activity, user_id_from, event, event_dt, load_dt, load_src)
SELECT
    luga.hk_l_user_group_activity,
    gl.user_id_from,
    gl.event,
    gl."datetime"            AS event_dt,
    NOW()                    AS load_dt,
    's3'                     AS load_src
FROM "ANALYTICS__STAGING".group_log gl
JOIN h_groups hg
  ON gl.group_id = hg.group_id
JOIN h_users hu
  ON gl.user_id  = hu.user_id
JOIN l_user_group_activity luga
  ON luga.hk_group_id = hg.hk_group_id
 AND luga.hk_user_id  = hu.hk_user_id
WHERE NOT EXISTS (
    SELECT 1
    FROM s_auth_history s
    WHERE s.hk_l_user_group_activity = luga.hk_l_user_group_activity
      AND s.event     = gl.event
      AND s.event_dt  = gl."datetime"
      AND COALESCE(s.user_id_from, -1) = COALESCE(gl.user_id_from, -1)
)
;

SELECT COUNT(*) AS s_auth_history_rows FROM s_auth_history;

