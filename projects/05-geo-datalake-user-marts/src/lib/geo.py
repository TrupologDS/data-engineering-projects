import math
from pyspark.sql import functions as F

CITY_TZ = {
    "Sydney": "Australia/Sydney",
    "Newcastle": "Australia/Sydney",
    "Maitland": "Australia/Sydney",
    "Wollongong": "Australia/Sydney",
    "Canberra": "Australia/Sydney",

    "Melbourne": "Australia/Melbourne",
    "Cranbourne": "Australia/Melbourne",
    "Geelong": "Australia/Melbourne",
    "Ballarat": "Australia/Melbourne",
    "Bendigo": "Australia/Melbourne",

    "Brisbane": "Australia/Brisbane",
    "Gold Coast": "Australia/Brisbane",
    "Ipswich": "Australia/Brisbane",
    "Toowoomba": "Australia/Brisbane",
    "Cairns": "Australia/Brisbane",
    "Townsville": "Australia/Brisbane",
    "Mackay": "Australia/Brisbane",
    "Rockhampton": "Australia/Brisbane",

    "Adelaide": "Australia/Adelaide",
    "Perth": "Australia/Perth",
    "Bunbury": "Australia/Perth",
    "Hobart": "Australia/Hobart",
    "Launceston": "Australia/Hobart",
    "Darwin": "Australia/Darwin",
}

def read_geo_dim(spark, geo_csv_path: str):
    geo_raw = (
        spark.read
        .option("header", True)
        .option("sep", ";")
        .csv(geo_csv_path)
    )

    geo = (
        geo_raw
        .withColumn("zone_id", F.trim(F.col("id")).cast("int"))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("city_lat", F.regexp_replace(F.trim(F.col("lat")), ",", ".").cast("double"))
        .withColumn("city_lon", F.regexp_replace(F.trim(F.col("lng")), ",", ".").cast("double"))
        .select("zone_id", "city", "city_lat", "city_lon")
    )

    tz_map = F.create_map(*[F.lit(x) for kv in CITY_TZ.items() for x in kv])
    geo = geo.withColumn("timezone", F.element_at(tz_map, F.col("city")))
    return geo


def message_time_utc(date_col, datetime_str_col, message_ts_str_col):
    dt_ts = F.to_timestamp(datetime_str_col, "yyyy-MM-dd HH:mm:ss")

    date_str = F.date_format(date_col, "yyyy-MM-dd")
    time_micro = F.substring(message_ts_str_col, 12, 15)
    time_sec = F.substring(message_ts_str_col, 12, 8)

    msg_ts_fixed = F.coalesce(
        F.to_timestamp(F.concat(date_str, F.lit(" "), time_micro), "yyyy-MM-dd HH:mm:ss.SSSSSS"),
        F.to_timestamp(F.concat(date_str, F.lit(" "), time_sec), "yyyy-MM-dd HH:mm:ss"),
    )

    return F.coalesce(dt_ts, msg_ts_fixed)


def haversine_km(lat1_deg, lon1_deg, lat2_deg, lon2_deg):
    R = 6371.0
    deg2rad = math.pi / 180.0

    lat1 = lat1_deg * F.lit(deg2rad)
    lon1 = lon1_deg * F.lit(deg2rad)
    lat2 = lat2_deg * F.lit(deg2rad)
    lon2 = lon2_deg * F.lit(deg2rad)

    a = (
        F.pow(F.sin((lat2 - lat1) / F.lit(2.0)), 2)
        + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin((lon2 - lon1) / F.lit(2.0)), 2)
    )
    return F.lit(2.0 * R) * F.asin(F.sqrt(a))
