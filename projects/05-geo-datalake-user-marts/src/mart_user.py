import argparse
import logging

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lib.spark import get_spark
from lib.utils import build_paths, write_partition
from lib.geo import read_geo_dim, message_time_utc, haversine_km


log = logging.getLogger("mart_user")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def build_message_geo_for_date(spark, paths, dt: str, geo_dim):
    events = (spark.read.parquet(paths.events_path)
        .where(F.col("date") == F.lit(dt))
        .where(F.col("event_type") == F.lit("message"))
    )

    time_utc = message_time_utc(
        F.col("date"),
        F.col("event.datetime"),
        F.col("event.message_ts"),
    )

    msgs = (events.select(
            F.col("event.message_id").alias("message_id"),
            F.col("event.message_from").alias("user_id"),
            F.col("event.message_to").alias("message_to"),
            F.col("event.message_channel_to").alias("channel_id"),
            time_utc.alias("time_utc"),
            F.col("lat").alias("msg_lat"),
            F.col("lon").alias("msg_lon"),
            F.col("date"),
        )
        .withColumn("row_id", F.monotonically_increasing_id())
    )

    geo_small = geo_dim.select("zone_id", "city", "timezone", "city_lat", "city_lon")

    cand = (msgs.crossJoin(F.broadcast(geo_small))
        .withColumn("distance_km", haversine_km(F.col("msg_lat"), F.col("msg_lon"), F.col("city_lat"), F.col("city_lon")))
    )

    w = Window.partitionBy("row_id").orderBy(F.col("distance_km").asc())
    msg_geo = (cand
        .withColumn("rn", F.row_number().over(w))
        .where(F.col("rn") == 1)
        .drop("rn", "row_id", "city_lat", "city_lon")
        .select(
            "message_id", "user_id", "message_to", "channel_id",
            "time_utc", "msg_lat", "msg_lon",
            "zone_id", "city", "timezone",
            "distance_km", "date",
        )
    )
    return msg_geo


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="YYYY-MM-DD")
    ap.add_argument("--events-path", default="/user/master/data/geo/events")
    ap.add_argument("--hdfs-base", default=None)
    ap.add_argument("--only-message-geo", action="store_true", help="Only refresh stg/message_geo for the selected date and exit")
    args = ap.parse_args()

    spark = get_spark(f"mart_user_{args.date}")
    paths = build_paths(hdfs_base=args.hdfs_base, events_path=args.events_path)

    geo_dim = read_geo_dim(spark, paths.raw_geo_csv)
    geo_dim.write.mode("overwrite").parquet(paths.stg_geo_dim)
    log.info("geo_dim written to %s", paths.stg_geo_dim)

    msg_geo = build_message_geo_for_date(spark, paths, args.date, geo_dim)
    out_msg = write_partition(msg_geo, paths.stg_message_geo, "date", args.date)
    log.info("message_geo written to %s", out_msg)

    if args.only_message_geo:
        spark.stop()
        return

    all_msg = (spark.read.parquet(paths.stg_message_geo)
        .withColumn("date", F.to_date("date"))
        .where(F.col("date") <= F.lit(args.date))
    )

    w_last = Window.partitionBy("user_id").orderBy(F.col("time_utc").desc(), F.col("message_id").desc())
    user_last = (all_msg
        .withColumn("rn", F.row_number().over(w_last))
        .where(F.col("rn") == 1)
        .drop("rn")
        .withColumn("local_time", F.from_utc_timestamp(F.col("time_utc"), F.col("timezone")))
        .select("user_id","time_utc","local_time","zone_id","city","timezone","msg_lat","msg_lon","date")
    )
    user_last.write.mode("overwrite").parquet(paths.stg_user_last)
    log.info("user_last_message_geo written to %s", paths.stg_user_last)

    w_first = Window.partitionBy("user_id").orderBy(F.col("time_utc").asc(), F.col("message_id").asc())
    user_first = (all_msg
        .withColumn("rn", F.row_number().over(w_first))
        .where(F.col("rn") == 1)
        .drop("rn")
        .select(
            F.col("user_id"),
            F.col("time_utc").alias("first_time_utc"),
            F.col("zone_id"),
            F.col("city"),
            F.col("timezone"),
        )
    )
    user_first.write.mode("overwrite").parquet(paths.stg_user_first)
    log.info("user_first_message_geo written to %s", paths.stg_user_first)

    w_order = Window.partitionBy("user_id").orderBy(F.col("time_utc"), F.col("message_id"))
    prev_city = F.lag("city").over(w_order)
    is_new_city = F.when(prev_city.isNull() | (prev_city != F.col("city")), F.lit(1)).otherwise(F.lit(0))
    seg_id = F.sum(is_new_city).over(w_order.rowsBetween(Window.unboundedPreceding, 0))

    msg_seg = (all_msg.select("user_id","message_id","time_utc","city")
        .withColumn("seg_id", seg_id)
    )

    segments = (msg_seg
        .groupBy("user_id","seg_id")
        .agg(
            F.min("time_utc").alias("seg_start"),
            F.max("time_utc").alias("seg_end"),
            F.first("city").alias("seg_city"),
        )
        .withColumn("duration_days", F.datediff(F.to_date("seg_end"), F.to_date("seg_start")))
    )

    travels = (segments
        .groupBy("user_id")
        .agg(F.sort_array(F.collect_list(F.struct(F.col("seg_start").alias("ts"), F.col("seg_city").alias("city")))).alias("arr"))
        .select("user_id", F.expr("transform(arr, x -> x.city)").alias("travel_array"))
        .withColumn("travel_count", F.size("travel_array"))
    )

    w_home = Window.partitionBy("user_id").orderBy(F.col("seg_end").desc())
    home_city = (segments
        .where(F.col("duration_days") >= 27)
        .withColumn("rn", F.row_number().over(w_home))
        .where(F.col("rn") == 1)
        .select("user_id", F.col("seg_city").alias("home_city"))
    )

    base = user_last.select(
        "user_id",
        F.col("city").alias("act_city"),
        "local_time",
    )

    user_mart = (base
        .join(home_city, "user_id", "left")
        .join(travels, "user_id", "left")
        .select("user_id","act_city","home_city","travel_count","travel_array","local_time")
    )

    out_user = write_partition(user_mart, paths.mart_user, "dt", args.date)
    log.info("user_mart written to %s", out_user)

    spark.stop()


if __name__ == "__main__":
    main()
