import argparse
import logging

from pyspark.sql import functions as F

from lib.spark import get_spark
from lib.utils import build_paths, write_partition
from lib.geo import haversine_km


log = logging.getLogger("mart_friends")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (ds)")
    ap.add_argument("--events-path", default="/user/master/data/geo/events")
    ap.add_argument("--hdfs-base", default=None)
    args = ap.parse_args()

    spark = get_spark(f"mart_friends_{args.date}")
    paths = build_paths(hdfs_base=args.hdfs_base, events_path=args.events_path)

    user_last = (spark.read.parquet(paths.stg_user_last)
        .select(
            F.col("user_id").cast("long").alias("user_id"),
            F.col("zone_id").cast("int").alias("zone_id"),
            "timezone",
            F.col("msg_lat").cast("double").alias("lat"),
            F.col("msg_lon").cast("double").alias("lon"),
        )
        .where(F.col("lat").isNotNull() & F.col("lon").isNotNull() & F.col("zone_id").isNotNull())
    )

    msg_geo = (spark.read.parquet(paths.stg_message_geo)
        .withColumn("date", F.to_date("date"))
        .where(F.col("date") <= F.lit(args.date))
        .where(F.col("message_to").isNotNull())
        .select(
            F.least(F.col("user_id").cast("long"), F.col("message_to").cast("long")).alias("user_left"),
            F.greatest(F.col("user_id").cast("long"), F.col("message_to").cast("long")).alias("user_right"),
        )
        .distinct()
    )

    subs = (spark.read.parquet(paths.events_path)
        .where(F.col("date") <= F.lit(args.date))
        .where(F.col("event_type") == "subscription")
        .select(
            F.col("event.subscription_channel").alias("channel_id"),
            F.col("event.user").cast("long").alias("user_id"),
        )
        .where(F.col("user_id").isNotNull() & F.col("channel_id").isNotNull())
        .distinct()
    )

    subs = subs.join(user_last.select("user_id","zone_id"), "user_id", "inner")

    l = subs.alias("l")
    r = subs.alias("r")
    cand = (l.join(
            r,
            (F.col("l.channel_id") == F.col("r.channel_id")) &
            (F.col("l.zone_id") == F.col("r.zone_id")) &
            (F.col("l.user_id") < F.col("r.user_id"))
        )
        .select(
            F.col("l.user_id").alias("user_left"),
            F.col("r.user_id").alias("user_right"),
            F.col("l.zone_id").alias("zone_id"),
        )
        .distinct()
    )

    cand = cand.join(msg_geo, ["user_left","user_right"], "left_anti")

    ul = user_last.select(
        F.col("user_id").alias("user_left"),
        F.col("lat").alias("lat_left"),
        F.col("lon").alias("lon_left"),
        F.col("timezone").alias("tz_left")
    )
    ur = user_last.select(
        F.col("user_id").alias("user_right"),
        F.col("lat").alias("lat_right"),
        F.col("lon").alias("lon_right"),
    )

    cand = (cand.join(ul, "user_left", "inner")
                .join(ur, "user_right", "inner")
                .withColumn("distance_km", haversine_km(F.col("lat_left"), F.col("lon_left"), F.col("lat_right"), F.col("lon_right")))
                .where(F.col("distance_km") <= F.lit(1.0))
    )

    processed_dttm = F.to_timestamp(F.lit(f"{args.date} 00:00:00"))
    out = (cand
        .withColumn("processed_dttm", processed_dttm)
        .withColumn("local_time", F.from_utc_timestamp(F.col("processed_dttm"), F.col("tz_left")))
        .select("user_left","user_right","processed_dttm","zone_id","local_time")
    )

    out_path = write_partition(out, paths.mart_friends, "dt", args.date)
    log.info("friends_mart written to %s", out_path)

    spark.stop()


if __name__ == "__main__":
    main()
