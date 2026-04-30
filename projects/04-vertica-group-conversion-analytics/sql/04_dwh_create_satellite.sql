SET SEARCH_PATH TO "ANALYTICS__DWH";

DROP TABLE IF EXISTS s_auth_history CASCADE;

CREATE TABLE s_auth_history
(
    hk_l_user_group_activity BIGINT NOT NULL
        REFERENCES l_user_group_activity (hk_l_user_group_activity),
    user_id_from INT,
    event        VARCHAR(16),
    event_dt     TIMESTAMP,
    load_dt      DATETIME,
    load_src     VARCHAR(20)
)
ORDER BY load_dt
SEGMENTED BY hk_l_user_group_activity ALL NODES
PARTITION BY load_dt::DATE
GROUP BY calendar_hierarchy_day(load_dt::DATE, 3, 2)
;

