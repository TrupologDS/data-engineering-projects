SET SEARCH_PATH TO "ANALYTICS__DWH";

CREATE OR REPLACE VIEW v_oldest_groups_conversion AS
WITH
oldest_groups AS (
    SELECT hk_group_id, group_id, registration_dt
    FROM h_groups
    ORDER BY registration_dt
    LIMIT 10
),
user_group_log AS (
    SELECT
        luga.hk_group_id,
        COUNT(DISTINCT luga.hk_user_id) AS cnt_added_users
    FROM l_user_group_activity AS luga
    JOIN s_auth_history AS sah
      ON sah.hk_l_user_group_activity = luga.hk_l_user_group_activity
    WHERE sah.event = 'add'
      AND luga.hk_group_id IN (SELECT hk_group_id FROM oldest_groups)
    GROUP BY luga.hk_group_id
),
user_group_messages AS (
    SELECT
        lgd.hk_group_id,
        COUNT(DISTINCT lum.hk_user_id) AS cnt_users_in_group_with_messages
    FROM l_groups_dialogs AS lgd
    JOIN l_user_message   AS lum
      ON lum.hk_message_id = lgd.hk_message_id
    WHERE lgd.hk_group_id IN (SELECT hk_group_id FROM oldest_groups)
    GROUP BY lgd.hk_group_id
),
names AS (
    SELECT hk_group_id, MAX(group_name) AS group_name
    FROM s_group_name
    GROUP BY hk_group_id
)
SELECT
    og.hk_group_id,
    og.group_id,
    COALESCE(n.group_name, '(unknown)') AS group_name,
    og.registration_dt,
    COALESCE(ugl.cnt_added_users, 0)                                  AS cnt_added_users,
    COALESCE(ugm.cnt_users_in_group_with_messages, 0)                 AS cnt_users_in_group_with_messages,
    CASE
        WHEN COALESCE(ugl.cnt_added_users, 0) = 0 THEN 0
        ELSE COALESCE(ugm.cnt_users_in_group_with_messages, 0)::FLOAT
             / NULLIF(ugl.cnt_added_users, 0)
    END AS group_conversion
FROM oldest_groups og
LEFT JOIN user_group_log      ugl ON ugl.hk_group_id = og.hk_group_id
LEFT JOIN user_group_messages ugm ON ugm.hk_group_id = og.hk_group_id
LEFT JOIN names               n   ON n.hk_group_id   = og.hk_group_id
;

