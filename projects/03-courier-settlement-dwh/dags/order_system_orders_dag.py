from datetime import timedelta, datetime, timezone
import json
import pendulum
import logging

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pymongo import MongoClient
from bson.json_util import dumps as bson_dumps
from psycopg2.extras import execute_values

WF_KEY = "ordersystem_orders_workflow"
BATCH_SIZE = 1000


def _mongo_client():
    cert_path = Variable.get("MONGO_DB_CERTIFICATE_PATH")
    db_user = Variable.get("MONGO_DB_USER")
    db_pw = Variable.get("MONGO_DB_PASSWORD")
    rs = Variable.get("MONGO_DB_REPLICA_SET")
    db = Variable.get("MONGO_DB_DATABASE_NAME")
    host = Variable.get("MONGO_DB_HOST")

    uri = (
        f"mongodb://{db_user}:{db_pw}@{host}/"
        f"?replicaSet={rs}&authSource={db}&tls=true"
    )
    return MongoClient(uri, tlsCAFile=cert_path)


@dag(
    dag_id="sprint5_example_stg_order_system_orders",
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "example", "stg", "origin", "orders"],
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def sprint5_example_stg_order_system_orders():
    @task(task_id="orders_load_incremental")
    def orders_load_incremental():
        log = logging.getLogger("orders_load_incremental")
        dwh = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        mongo = _mongo_client()

        dbname = Variable.get("MONGO_DB_DATABASE_NAME")
        coll = mongo[dbname]["orders"]

        dwh.run(
            """
            CREATE SCHEMA IF NOT EXISTS stg;

            CREATE TABLE IF NOT EXISTS stg.ordersystem_orders (
                id           SERIAL PRIMARY KEY,
                object_id    VARCHAR  NOT NULL,
                object_value TEXT     NOT NULL,
                update_ts    TIMESTAMP WITHOUT TIME ZONE NOT NULL,
                CONSTRAINT ordersystem_orders_object_id_uindex UNIQUE (object_id)
            );

            CREATE TABLE IF NOT EXISTS stg.srv_wf_settings (
                id                 SERIAL  PRIMARY KEY,
                workflow_key       VARCHAR NOT NULL UNIQUE,
                workflow_settings  JSON    NOT NULL
            );
        """
        )

        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        last_loaded_id = ""
        with dwh.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT workflow_settings FROM stg.srv_wf_settings WHERE workflow_key = %s",
                    (WF_KEY,),
                )
                row = cur.fetchone()
                if row and row[0]:
                    try:
                        payload = (
                            json.loads(row[0]) if isinstance(row[0], str) else row[0]
                        )
                        raw_ts = str(
                            payload.get("last_loaded_ts", "1970-01-01T00:00:00+00:00")
                        )
                        if raw_ts.endswith("Z"):
                            raw_ts = raw_ts.replace("Z", "+00:00")
                        last_loaded_ts = datetime.fromisoformat(raw_ts)
                        if last_loaded_ts.tzinfo is None:
                            last_loaded_ts = last_loaded_ts.replace(tzinfo=timezone.utc)
                        last_loaded_id = str(payload.get("last_loaded_id", "")) or ""
                    except Exception:
                        last_loaded_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
                        last_loaded_id = ""

        processed_total = 0
        cur_ts = last_loaded_ts
        cur_id = last_loaded_id

        while True:
            mongo_filter = {
                "$or": [
                    {"update_ts": {"$gt": cur_ts}},
                    {"$and": [{"update_ts": cur_ts}, {"_id": {"$gt": cur_id}}]},
                    {
                        "$and": [
                            {"$expr": {"$eq": [{"$type": "$update_ts"}, "string"]}},
                            {
                                "update_ts": {
                                    "$gt": cur_ts.astimezone(timezone.utc).strftime(
                                        "%Y-%m-%dT%H:%M:%S"
                                    )
                                }
                            },
                        ]
                    },
                ]
            }

            docs = list(
                coll.find(mongo_filter)
                .sort([("update_ts", 1), ("_id", 1)])
                .limit(BATCH_SIZE)
            )
            if not docs:
                break

            def _to_row(doc):
                obj_id = str(doc.get("_id") or doc.get("id"))
                obj_val = bson_dumps(doc, ensure_ascii=False)
                uts = doc["update_ts"]
                if hasattr(uts, "tzinfo") and uts.tzinfo is not None:
                    uts = uts.astimezone(timezone.utc).replace(tzinfo=None)
                return (obj_id, obj_val, uts)

            rows = [_to_row(d) for d in docs]
            new_last_ts = docs[-1]["update_ts"]
            new_last_id = str(docs[-1]["_id"])
            if hasattr(new_last_ts, "tzinfo") and new_last_ts.tzinfo is None:
                new_last_ts = new_last_ts.replace(tzinfo=timezone.utc)

            with dwh.get_conn() as conn:
                with conn.cursor() as cur:
                    execute_values(
                        cur,
                        """
                        INSERT INTO stg.ordersystem_orders (object_id, object_value, update_ts)
                        VALUES %s
                        ON CONFLICT (object_id) DO UPDATE
                          SET object_value = EXCLUDED.object_value,
                              update_ts    = EXCLUDED.update_ts
                        """,
                        rows,
                        page_size=1000,
                    )

                    cur.execute(
                        """
                        INSERT INTO stg.srv_wf_settings (workflow_key, workflow_settings)
                        VALUES (%s, %s::json)
                        ON CONFLICT (workflow_key) DO UPDATE
                          SET workflow_settings = EXCLUDED.workflow_settings
                        """,
                        (
                            WF_KEY,
                            json.dumps(
                                {
                                    "last_loaded_ts": (
                                        new_last_ts
                                        if hasattr(new_last_ts, "isoformat")
                                        else cur_ts
                                    ).isoformat(),
                                    "last_loaded_id": new_last_id,
                                }
                            ),
                        ),
                    )

                    conn.commit()

            processed_total += len(rows)
            cur_ts, cur_id = new_last_ts, new_last_id

            if len(rows) < BATCH_SIZE:
                break

        log.info(f"Inserted/updated rows: {processed_total}")
        return processed_total

    orders_load_incremental()


order_orders_stg_dag = sprint5_example_stg_order_system_orders()
