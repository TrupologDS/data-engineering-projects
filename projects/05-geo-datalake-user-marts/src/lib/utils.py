import getpass
from dataclasses import dataclass
from typing import Optional

@dataclass(frozen=True)
class HDFSPaths:
    user: str
    hdfs_base: str
    events_path: str

    raw_geo_csv: str
    stg_geo_dim: str
    stg_message_geo: str
    stg_user_last: str
    stg_user_first: str

    mart_user: str
    mart_zone: str
    mart_friends: str


def build_paths(
    hdfs_base: Optional[str] = None,
    events_path: str = "/user/master/data/geo/events",
    user: Optional[str] = None,
) -> HDFSPaths:
    if user is None:
        user = getpass.getuser()
    if hdfs_base is None:
        hdfs_base = f"/user/{user}/datalake"

    return HDFSPaths(
        user=user,
        hdfs_base=hdfs_base,
        events_path=events_path,

        raw_geo_csv=f"{hdfs_base}/raw/geo/geo.csv",
        stg_geo_dim=f"{hdfs_base}/stg/geo_dim",
        stg_message_geo=f"{hdfs_base}/stg/message_geo",
        stg_user_last=f"{hdfs_base}/stg/user_last_message_geo",
        stg_user_first=f"{hdfs_base}/stg/user_first_message_geo",

        mart_user=f"{hdfs_base}/mart/user_mart",
        mart_zone=f"{hdfs_base}/mart/zone_mart",
        mart_friends=f"{hdfs_base}/mart/friends_mart",
    )


def write_partition(df, root_path: str, part_col: str, part_value: str, mode: str = "overwrite") -> str:
    out_path = f"{root_path}/{part_col}={part_value}"
    df.drop(part_col).write.mode(mode).parquet(out_path)
    return out_path
