import os
import shutil

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType
from pyspark.sql.functions import from_json, col, unix_timestamp, current_timestamp, lit, to_json, struct


def getenv(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value not in (None, "") else default


def kafka_jaas(user: str, password: str) -> str:
    return (
        'org.apache.kafka.common.security.scram.ScramLoginModule required '
        f'username="{user}" password="{password}";'
    )


def build_spark(app_name: str) -> SparkSession:
    spark_jars_packages = ",".join(
        [
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0",
            "org.postgresql:postgresql:42.4.0",
        ]
    )

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", spark_jars_packages)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main() -> None:
    kafka_bootstrap = getenv(
        "KAFKA_BOOTSTRAP",
        "localhost:9092",
    )
    kafka_user = getenv("KAFKA_USER", "")
    kafka_pass = getenv("KAFKA_PASS", "")
    topic_in = getenv("TOPIC_IN", "restaurant_promotions")
    topic_out = getenv("TOPIC_OUT", "restaurant_promotion_notifications")

    pg_remote_url = getenv(
        "PG_REMOTE_URL",
        "jdbc:postgresql://localhost:5432/de",
    )
    pg_remote_table = getenv("PG_REMOTE_TABLE", "subscribers_restaurants")
    pg_remote_user = getenv("PG_REMOTE_USER", "postgres")
    pg_remote_pass = getenv("PG_REMOTE_PASS", "")

    pg_local_url = getenv("PG_LOCAL_URL", "jdbc:postgresql://localhost:5432/de")
    pg_local_table = getenv("PG_LOCAL_TABLE", "subscribers_feedback")
    pg_local_user = getenv("PG_LOCAL_USER", "jovyan")
    pg_local_pass = getenv("PG_LOCAL_PASS", "jovyan")

    checkpoint_dir = getenv(
        "CHECKPOINT_DIR",
        "/tmp/checkpoints/restaurant_subscribe_streaming_service",
    )
    reset_checkpoint = getenv("RESET_CHECKPOINT", "0").lower() in ("1", "true", "yes")

    if reset_checkpoint:
        shutil.rmtree(checkpoint_dir, ignore_errors=True)
    os.makedirs(checkpoint_dir, exist_ok=True)

    spark = build_spark("RestaurantSubscribeStreamingService")

    subscribers_restaurant_df = (
        spark.read
        .format("jdbc")
        .option("url", pg_remote_url)
        .option("dbtable", pg_remote_table)
        .option("user", pg_remote_user)
        .option("password", pg_remote_pass)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    restaurant_read_stream_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "SCRAM-SHA-512")
        .option("kafka.sasl.jaas.config", kafka_jaas(kafka_user, kafka_pass))
        .option("subscribe", topic_in)
        .option("startingOffsets", "latest")
        .load()
    )

    incoming_message_schema = StructType(
        [
            StructField("restaurant_id", StringType(), True),
            StructField("adv_campaign_id", StringType(), True),
            StructField("adv_campaign_content", StringType(), True),
            StructField("adv_campaign_owner", StringType(), True),
            StructField("adv_campaign_owner_contact", StringType(), True),
            StructField("adv_campaign_datetime_start", LongType(), True),
            StructField("adv_campaign_datetime_end", LongType(), True),
            StructField("datetime_created", LongType(), True),
        ]
    )

    parsed_stream_df = (
        restaurant_read_stream_df
        .select(from_json(col("value").cast("string"), incoming_message_schema).alias("data"))
        .select("data.*")
    )

    now_utc = unix_timestamp()

    filtered_stream_df = (
        parsed_stream_df
        .filter(
            (col("adv_campaign_datetime_start") <= now_utc)
            & (col("adv_campaign_datetime_end") >= now_utc)
        )
    )

    joined_df = (
        filtered_stream_df.alias("campaigns")
        .join(
            subscribers_restaurant_df.alias("subs"),
            col("campaigns.restaurant_id") == col("subs.restaurant_id"),
            how="inner",
        )
        .select(
            col("campaigns.restaurant_id"),
            col("campaigns.adv_campaign_id"),
            col("campaigns.adv_campaign_content"),
            col("campaigns.adv_campaign_owner"),
            col("campaigns.adv_campaign_owner_contact"),
            col("campaigns.adv_campaign_datetime_start"),
            col("campaigns.adv_campaign_datetime_end"),
            col("campaigns.datetime_created"),
            col("subs.client_id"),
            current_timestamp().cast("long").alias("trigger_datetime_created"),
        )
    )

    def foreach_batch_function(df, epoch_id: int) -> None:
        df.persist()

        if df.rdd.isEmpty():
            df.unpersist()
            return

        (
            df.withColumn("feedback", lit(None).cast("string"))
            .write
            .format("jdbc")
            .option("url", pg_local_url)
            .option("dbtable", pg_local_table)
            .option("user", pg_local_user)
            .option("password", pg_local_pass)
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

        (
            df.select(
                to_json(
                    struct(
                        "restaurant_id",
                        "adv_campaign_id",
                        "adv_campaign_content",
                        "adv_campaign_owner",
                        "adv_campaign_owner_contact",
                        "adv_campaign_datetime_start",
                        "adv_campaign_datetime_end",
                        "datetime_created",
                        "client_id",
                        "trigger_datetime_created",
                    )
                ).alias("value")
            )
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .option("kafka.security.protocol", "SASL_SSL")
            .option("kafka.sasl.mechanism", "SCRAM-SHA-512")
            .option("kafka.sasl.jaas.config", kafka_jaas(kafka_user, kafka_pass))
            .option("topic", topic_out)
            .save()
        )

        df.unpersist()

    (
        joined_df.writeStream
        .foreachBatch(foreach_batch_function)
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
