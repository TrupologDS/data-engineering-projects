# dags/bonus_system_ranks_dag.py
#
#   1) ranks  -> stg.bonussystem_ranks (full load)
#   2) users  -> stg.bonussystem_users (full load)
#
#   - PG_WAREHOUSE_CONNECTION            (DWH: localhost de)
#

from datetime import timedelta
import io
import json
import pendulum

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


DAG_ID = "sprint5_example_stg_bonus_system_ranks"
WF_KEY_EVENTS = "bonus_system_events_workflow"


@dag(
    dag_id=DAG_ID,
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "stg", "bonus-system"],
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def _dag():
    @task(task_id="load_ranks_full_state")
    def load_ranks_full_state():
        src = PostgresHook(postgres_conn_id="PG_ORIGIN_BONUS_SYSTEM_CONNECTION")
        dst = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        dst.run(
            """
            CREATE SCHEMA IF NOT EXISTS stg;
            CREATE TABLE IF NOT EXISTS stg.bonussystem_ranks (
                id                     INTEGER       PRIMARY KEY,
                name                   VARCHAR(2048) NOT NULL,
                bonus_percent          NUMERIC(19,5) NOT NULL,
                min_payment_threshold  NUMERIC(19,5) NOT NULL
            );
        """
        )

        dst.run("TRUNCATE TABLE stg.bonussystem_ranks;")

        copy_out_sql = """
            COPY (
                SELECT id, name, bonus_percent, min_payment_threshold
                FROM public.ranks
                ORDER BY id
            ) TO STDOUT WITH (FORMAT CSV)
        """
        buf = io.StringIO()
        with src.get_conn() as conn_src, conn_src.cursor() as cur_src:
            cur_src.copy_expert(copy_out_sql, buf)

        buf.seek(0)
        copy_in_sql = """
            COPY stg.bonussystem_ranks (id, name, bonus_percent, min_payment_threshold)
            FROM STDIN WITH (FORMAT CSV)
        """
        with dst.get_conn() as conn_dst, conn_dst.cursor() as cur_dst:
            cur_dst.copy_expert(copy_in_sql, buf)
            conn_dst.commit()

    @task(task_id="load_users_full_state")
    def load_users_full_state():
        src = PostgresHook(postgres_conn_id="PG_ORIGIN_BONUS_SYSTEM_CONNECTION")
        dst = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        dst.run(
            """
            CREATE SCHEMA IF NOT EXISTS stg;
            CREATE TABLE IF NOT EXISTS stg.bonussystem_users (
                id            INTEGER PRIMARY KEY,
                order_user_id TEXT    NOT NULL
            );
        """
        )

        dst.run("TRUNCATE TABLE stg.bonussystem_users;")

        copy_out_sql = """
            COPY (
                SELECT id, order_user_id
                FROM public.users
                ORDER BY id
            ) TO STDOUT WITH (FORMAT CSV)
        """
        buf = io.StringIO()
        with src.get_conn() as conn_src, conn_src.cursor() as cur_src:
            cur_src.copy_expert(copy_out_sql, buf)

        buf.seek(0)
        copy_in_sql = """
            COPY stg.bonussystem_users (id, order_user_id)
            FROM STDIN WITH (FORMAT CSV)
        """
        with dst.get_conn() as conn_dst, conn_dst.cursor() as cur_dst:
            cur_dst.copy_expert(copy_in_sql, buf)
            conn_dst.commit()

    @task(task_id="events_load_incremental")
    def events_load_incremental():
        src = PostgresHook(postgres_conn_id="PG_ORIGIN_BONUS_SYSTEM_CONNECTION")
        dst = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        dst.run(
            """
            CREATE SCHEMA IF NOT EXISTS stg;

            CREATE TABLE IF NOT EXISTS stg.bonussystem_events (
                id          INTEGER     PRIMARY KEY,
                event_ts    TIMESTAMP   NOT NULL,
                event_type  VARCHAR     NOT NULL,
                event_value TEXT        NOT NULL
            );

            CREATE TABLE IF NOT EXISTS stg.srv_wf_settings (
                id                 SERIAL       PRIMARY KEY,
                workflow_key       VARCHAR      NOT NULL UNIQUE,
                workflow_settings  JSON         NOT NULL
            );
        """
        )

        last_loaded_id = 0
        with dst.get_conn() as conn_dst, conn_dst.cursor() as cur_dst:
            cur_dst.execute(
                "SELECT workflow_settings FROM stg.srv_wf_settings WHERE workflow_key = %s",
                (WF_KEY_EVENTS,),
            )
            row = cur_dst.fetchone()
            if row:
                try:
                    last_loaded_id = int(json.loads(row[0])["last_loaded_id"])
                except Exception:
                    last_loaded_id = 0

        with src.get_conn() as conn_src, conn_src.cursor() as cur_src:
            cur_src.execute(
                """
                SELECT id, event_ts, event_type, event_value::text
                FROM public.outbox
                WHERE id > %s
                ORDER BY id ASC
                """,
                (last_loaded_id,),
            )
            rows = cur_src.fetchall()

        if not rows:
            return

        new_last_id = rows[-1][0]

        with dst.get_conn() as conn_dst:
            with conn_dst.cursor() as cur_dst:
                execute_values(
                    cur_dst,
                    """
                    INSERT INTO stg.bonussystem_events (id, event_ts, event_type, event_value)
                    VALUES %s
                    ON CONFLICT (id) DO NOTHING
                    """,
                    rows,
                )

                cur_dst.execute(
                    """
                    INSERT INTO stg.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::json)
                    ON CONFLICT (workflow_key) DO UPDATE
                      SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (WF_KEY_EVENTS, json.dumps({"last_loaded_id": new_last_id})),
                )

                conn_dst.commit()

    load_ranks_full_state() >> load_users_full_state() >> events_load_incremental()


dag = _dag()
