CREATE SCHEMA IF NOT EXISTS "ANALYTICS__STAGING";
SET SEARCH_PATH TO "ANALYTICS__STAGING";

DROP TABLE IF EXISTS group_log CASCADE;

CREATE TABLE group_log
(
    group_id      INT         NOT NULL,
    user_id       INT         NOT NULL,
    user_id_from  INT,
    event         VARCHAR(16) NOT NULL,
    "datetime"    TIMESTAMP   NOT NULL
)
ORDER BY group_id, "datetime"
SEGMENTED BY HASH(group_id) ALL NODES
;

