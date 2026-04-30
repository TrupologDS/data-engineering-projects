# Geo Data Lake User Marts

## Overview

This project builds geo analytics marts in a Data Lake using PySpark and Airflow. It assigns message events to the nearest city, derives user location features, aggregates activity by zone, and creates friend recommendations based on subscriptions and proximity.

## Business Problem

Product and analytics teams need location-aware user features: current city, home city, travel history, regional activity, and likely local connections. These outputs support geo analytics, recommendations, and BI use cases.

## Objective

Prepare RAW/STG/MART Data Lake layers and build three daily marts: user geo profile, zone activity, and friend recommendations.

## Tech Stack

- PySpark
- Apache Airflow
- HDFS-style paths
- Parquet

## What I Built

- Geo dimension reader for city coordinates and IANA time zones.
- Message-to-city attribution using Haversine distance.
- STG outputs for message geography, first user location, and latest user location.
- User mart with actual city, home city, travel count, travel array, and local time.
- Zone mart with weekly and monthly message, reaction, subscription, and user metrics.
- Friends mart that identifies nearby users with shared channel subscriptions and no existing direct messages.
- Airflow DAG that runs marts daily in dependency order.

## Architecture / Data Flow

```mermaid
flowchart LR
    Events[events parquet] --> MsgGeo[stg/message_geo]
    Geo[raw/geo.csv] --> GeoDim[stg/geo_dim]
    GeoDim --> MsgGeo
    MsgGeo --> Last[stg/user_last_message_geo]
    MsgGeo --> First[stg/user_first_message_geo]
    Last --> UserMart[mart/user_mart]
    First --> ZoneMart[mart/zone_mart]
    Events --> ZoneMart
    Last --> FriendsMart[mart/friends_mart]
    Events --> FriendsMart
```

## Repository Structure

```text
dags/
  geo_datalake_marts.py
src/
  mart_user.py
  mart_zone.py
  mart_friends.py
  lib/
data/
  README.md
```

## How to Run

The scripts expect Spark access to the original event parquet dataset and a geo reference CSV in the configured Data Lake path.

Example local-style commands:

```bash
spark-submit src/mart_user.py --date 2022-05-01 --events-path /user/master/data/geo/events --hdfs-base /user/<user>/datalake
spark-submit src/mart_zone.py --date 2022-05-01 --events-path /user/master/data/geo/events --hdfs-base /user/<user>/datalake
spark-submit src/mart_friends.py --date 2022-05-01 --events-path /user/master/data/geo/events --hdfs-base /user/<user>/datalake
```

For Airflow, set `GEO_MART_SCRIPTS_DIR` to the directory that contains `mart_user.py`, `mart_zone.py`, and `mart_friends.py`.

## Key Engineering Concepts Demonstrated

- Data Lake RAW/STG/MART layout
- PySpark transformations
- Parquet partition writes
- Haversine distance calculations
- Window functions
- Time zone normalization
- Airflow orchestration

## Notes

Course-provided event data and the geo reference CSV are not included. See [data/README.md](data/README.md) for expected inputs.
