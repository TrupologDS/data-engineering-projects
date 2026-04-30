# Vertica Group Conversion Analytics

## Overview

This project extends an analytical Vertica warehouse with group activity data. It loads a group log from S3-compatible object storage, models user-group activity in the DWH layer, creates an analytical conversion view, and exports the result for downstream use.

## Business Problem

Marketing needs to understand how effectively older social groups convert added users into active message authors. The analysis requires combining group membership activity with existing group and message entities in the warehouse.

## Objective

Load group activity events into Vertica, model the new link and satellite structures, and calculate conversion for the oldest groups.

## Tech Stack

- Apache Airflow
- Python
- Vertica
- SQL
- S3-compatible object storage

## What I Built

- Airflow DAG to download `group_log.csv` from object storage.
- Vertica staging table for raw group events.
- DWH link table `l_user_group_activity`.
- DWH satellite table `s_auth_history`.
- Analytical view `v_oldest_groups_conversion`.
- CSV export DAG for the final conversion output.
- Sanitized connection handling through environment variables.

## Architecture / Data Flow

```mermaid
flowchart LR
    S3[S3-compatible bucket] --> File[group_log.csv]
    File --> STG[ANALYTICS__STAGING.group_log]
    STG --> L[l_user_group_activity]
    STG --> S[s_auth_history]
    Existing[Existing hubs and message links] --> V[v_oldest_groups_conversion]
    L --> V
    S --> V
    V --> CSV[oldest_groups_conversion.csv]
```

## Repository Structure

```text
dags/
  download_group_log.py
  load_group_log_to_vertica.py
  export_oldest_groups_conversion.py
sql/
  01_staging_create_group_log.sql
  02_dwh_create_link.sql
  03_dwh_insert_link.sql
  04_dwh_create_satellite.sql
  05_dwh_insert_satellite.sql
  06_dwh_create_view_conversion.sql
  07_dwh_analysis_cte_examples.sql
requirements.txt
.env.example
```

## How to Run

Create the required Vertica schemas and set environment variables before running the DAGs. [.env.example](.env.example) contains the full list:

```bash
export AWS_ACCESS_KEY_ID="<access-key>"
export AWS_SECRET_ACCESS_KEY="<secret-key>"
export VERTICA_HOST="<host>"
export VERTICA_PORT="5433"
export VERTICA_USER="<user>"
export VERTICA_PASSWORD="<password>"
export VERTICA_DB="dwh"
export VERTICA_SCHEMA_PREFIX="ANALYTICS"
```

Then run SQL files in numeric order and trigger the Airflow DAGs as needed. The scripts use `ANALYTICS__STAGING` and `ANALYTICS__DWH` as public-safe schema names; adjust `VERTICA_SCHEMA_PREFIX` or SQL schema names for your environment.

## Key Engineering Concepts Demonstrated

- Vertica DDL
- Projections, segmentation, and partitioning
- Data Vault-style link and satellite modeling
- Analytical view design
- Object storage ingestion
- Airflow operational workflows

## Notes

Real object storage credentials, Vertica credentials, original source files, and platform-specific container instructions are excluded.
