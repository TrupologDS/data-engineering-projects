import argparse
import logging
from datetime import datetime, timedelta

from pyspark.sql import functions as F

from lib.spark import get_spark
from lib.utils import build_paths, write_partition


log = logging.getLogger("mart_zone")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (ds)")
    ap.add_argument("--events-path", default="/user/master/data/geo/events")
    ap.add_argument("--hdfs-base", default=None)
    args = ap.parse_args()

    spark = get_spark(f"mart_zone_{args.date}")
    paths = build_paths(hdfs_base=args.hdfs_base, events_path=args.events_path)

    dt = datetime.strptime(args.date, "%Y-%m-%d").date()
    week_start = dt - timedelta(days=dt.weekday())
    month_start = dt.replace(day=1)

    week_start_str = week_start.isoformat()
    month_start_str = month_start.isoformat()
    dt_end_str = f"{args.date} 23:59:59"

    week_start_ts = F.to_timestamp(F.lit(f"{week_start_str} 00:00:00"))
    month_start_ts = F.to_timestamp(F.lit(f"{month_start_str} 00:00:00"))
    dt_end_ts = F.to_timestamp(F.lit(dt_end_str))

    geo_dim = spark.read.parquet(paths.stg_geo_dim).select("zone_id").distinct()

    msg = (spark.read.parquet(paths.stg_message_geo)
        .withColumn("date", F.to_date("date"))
        .where((F.col("date") >= F.lit(month_start_str)) & (F.col("date") <= F.lit(args.date)))
    )

    month_msg = msg.groupBy("zone_id").agg(F.count("*").alias("month_message"))
    week_msg = (msg.where(F.col("date") >= F.lit(week_start_str))
        .groupBy("zone_id").agg(F.count("*").alias("week_message"))
    )

    user_first = spark.read.parquet(paths.stg_user_first)

    month_user = (user_first
        .where((F.col("first_time_utc") >= month_start_ts) & (F.col("first_time_utc") <= dt_end_ts))
        .groupBy("zone_id").agg(F.count("*").alias("month_user"))
    )
    week_user = (user_first
        .where((F.col("first_time_utc") >= week_start_ts) & (F.col("first_time_utc") <= dt_end_ts))
        .groupBy("zone_id").agg(F.count("*").alias("week_user"))
    )

    user_last = spark.read.parquet(paths.stg_user_last).select("user_id", "zone_id")

    ev = (spark.read.parquet(paths.events_path)
        .where((F.col("date") >= F.lit(month_start_str)) & (F.col("date") <= F.lit(args.date)))
        .where(F.col("event_type").isin("reaction", "subscription"))
        .select(
            "event_type",
            F.to_timestamp(F.col("event.datetime"), "yyyy-MM-dd HH:mm:ss").alias("time_utc"),
            F.col("event.user").cast("long").alias("sub_user_id"),
            F.col("event.reaction_from").cast("long").alias("react_user_id"),
        )
        .withColumn(
            "user_id",
            F.when(F.col("event_type") == F.lit("subscription"), F.col("sub_user_id")).otherwise(F.col("react_user_id"))
        )
        .drop("sub_user_id", "react_user_id")
        .where(F.col("user_id").isNotNull())
    )

    ev = ev.join(user_last, "user_id", "inner").where(F.col("zone_id").isNotNull())

    month_ev = (ev.where((F.col("time_utc") >= month_start_ts) & (F.col("time_utc") <= dt_end_ts))
        .groupBy("zone_id")
        .agg(
            F.sum(F.when(F.col("event_type") == "reaction", 1).otherwise(0)).cast("long").alias("month_reaction"),
            F.sum(F.when(F.col("event_type") == "subscription", 1).otherwise(0)).cast("long").alias("month_subscription"),
        )
    )

    week_ev = (ev.where((F.col("time_utc") >= week_start_ts) & (F.col("time_utc") <= dt_end_ts))
        .groupBy("zone_id")
        .agg(
            F.sum(F.when(F.col("event_type") == "reaction", 1).otherwise(0)).cast("long").alias("week_reaction"),
            F.sum(F.when(F.col("event_type") == "subscription", 1).otherwise(0)).cast("long").alias("week_subscription"),
        )
    )

    base = (geo_dim
        .join(week_msg, "zone_id", "left")
        .join(week_ev, "zone_id", "left")
        .join(week_user, "zone_id", "left")
        .join(month_msg, "zone_id", "left")
        .join(month_ev, "zone_id", "left")
        .join(month_user, "zone_id", "left")
        .na.fill(0)
        .withColumn("week", F.lit(week_start_str).cast("date"))
        .withColumn("month", F.lit(month_start_str).cast("date"))
        .select(
            "month", "week", "zone_id",
            F.col("week_message").cast("long"),
            F.col("week_reaction").cast("long"),
            F.col("week_subscription").cast("long"),
            F.col("week_user").cast("long"),
            F.col("month_message").cast("long"),
            F.col("month_reaction").cast("long"),
            F.col("month_subscription").cast("long"),
            F.col("month_user").cast("long"),
        )
    )

    out_zone = write_partition(base, paths.mart_zone, "dt", args.date)
    log.info("zone_mart written to %s", out_zone)

    spark.stop()


if __name__ == "__main__":
    main()
