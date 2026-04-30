# Data Files

The original event parquet dataset and `geo.csv` reference file are not included in this public repository because they were provided in the project environment.

Expected inputs:

- Events parquet path, default: `/user/master/data/geo/events`
- Geo reference CSV, expected at: `<hdfs-base>/raw/geo/geo.csv`

The geo CSV is expected to contain city identifiers, city names, latitude, and longitude with semicolon separators.
