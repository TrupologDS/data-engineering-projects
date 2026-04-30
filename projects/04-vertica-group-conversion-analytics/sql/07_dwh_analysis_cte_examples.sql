WITH user_group_messages AS (
    SELECT
        lgd.hk_group_id,
        COUNT(DISTINCT lum.hk_user_id) AS cnt_users_in_group_with_messages
    FROM "ANALYTICS__DWH".l_groups_dialogs AS lgd
    JOIN "ANALYTICS__DWH".l_user_message  AS lum
      ON lum.hk_message_id = lgd.hk_message_id
    GROUP BY lgd.hk_group_id
)
SELECT hk_group_id, cnt_users_in_group_with_messages
FROM user_group_messages
ORDER BY cnt_users_in_group_with_messages DESC
LIMIT 10
;

WITH user_group_log AS (
    SELECT
        luga.hk_group_id,
        COUNT(DISTINCT luga.hk_user_id) AS cnt_added_users
    FROM "ANALYTICS__DWH".l_user_group_activity AS luga
    JOIN "ANALYTICS__DWH".h_groups              AS hg
      ON hg.hk_group_id = luga.hk_group_id
    JOIN "ANALYTICS__DWH".s_auth_history        AS sah
      ON sah.hk_l_user_group_activity = luga.hk_l_user_group_activity
    WHERE sah.event = 'add'
      AND luga.hk_group_id IN (
          SELECT hk_group_id
          FROM "ANALYTICS__DWH".h_groups
          ORDER BY registration_dt
          LIMIT 10
      )
    GROUP BY luga.hk_group_id
)
SELECT hk_group_id, cnt_added_users
FROM user_group_log
ORDER BY cnt_added_users DESC
LIMIT 10
;

WITH
oldest_groups AS (
    SELECT hk_group_id
    FROM "ANALYTICS__DWH".h_groups
    ORDER BY registration_dt
    LIMIT 10
),
user_group_log AS (
    SELECT
        luga.hk_group_id,
        COUNT(DISTINCT luga.hk_user_id) AS cnt_added_users
    FROM "ANALYTICS__DWH".l_user_group_activity AS luga
    JOIN "ANALYTICS__DWH".s_auth_history       AS sah
      ON sah.hk_l_user_group_activity = luga.hk_l_user_group_activity
    WHERE sah.event = 'add'
      AND luga.hk_group_id IN (SELECT hk_group_id FROM oldest_groups)
    GROUP BY luga.hk_group_id
),
user_group_messages AS (
    SELECT
        lgd.hk_group_id,
        COUNT(DISTINCT lum.hk_user_id) AS cnt_users_in_group_with_messages
    FROM "ANALYTICS__DWH".l_groups_dialogs AS lgd
    JOIN "ANALYTICS__DWH".l_user_message   AS lum
      ON lum.hk_message_id = lgd.hk_message_id
    WHERE lgd.hk_group_id IN (SELECT hk_group_id FROM oldest_groups)
    GROUP BY lgd.hk_group_id
)
SELECT
    ugl.hk_group_id,
    ugl.cnt_added_users,
    COALESCE(ugm.cnt_users_in_group_with_messages, 0) AS cnt_users_in_group_with_messages,
    COALESCE(ugm.cnt_users_in_group_with_messages, 0)::FLOAT
      / NULLIF(ugl.cnt_added_users, 0)                AS group_conversion
FROM user_group_log ugl
LEFT JOIN user_group_messages ugm
  ON ugm.hk_group_id = ugl.hk_group_id
ORDER BY group_conversion DESC
;

