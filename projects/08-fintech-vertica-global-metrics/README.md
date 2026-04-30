# Fintech Global Metrics DWH

## Overview

This project builds a Vertica DWH pipeline for financial transaction metrics. Airflow loads currency and transaction CSV files from object storage into staging tables, then calculates a daily global metrics mart.

## Business Problem

Finance and analytics teams need reliable daily metrics for transaction volume, account activity, and currency-normalized totals. The data arrives as object-storage files and must be loaded into an analytical database before reporting.

## Objective

Create Vertica staging and DWH structures, load daily source data from object storage, and build the `global_metrics` mart for October 2022 backfill and daily processing.

## Tech Stack

- Apache Airflow
- Python
- pandas
- boto3
- Vertica
- SQL

## What I Built

- Vertica DDL for staging transactions, staging currencies, and DWH global metrics.
- Airflow DAG to load daily currency rows and transaction rows from object storage.
- Chunked transaction CSV processing to limit memory usage.
- Vertica `COPY FROM STDIN` loading.
- Airflow DAG to calculate daily global metrics from staging.
- Currency conversion logic using configured base currency code.
- Filtering for completed transactions and non-test accounts.

## Architecture / Data Flow

```mermaid
flowchart LR
    S3[Object storage CSV files] --> Load[Airflow: s3_to_vertica_staging]
    Load --> STG1[STAGING.transactions]
    Load --> STG2[STAGING.currencies]
    STG1 --> Mart[Airflow: staging_to_dwh_global_metrics]
    STG2 --> Mart
    Mart --> GM[DWH.global_metrics]
```

## Repository Structure

```text
dags/
  01_s3_to_vertica_staging.py
  02_staging_to_dwh_global_metrics.py
sql/
  01_vertica_ddl.sql
.env.example
```

## How to Run

Create Vertica schemas, replace `__SCHEMA_PREFIX__` in `sql/01_vertica_ddl.sql` with your schema prefix, and run the DDL.

Set environment variables from [.env.example](.env.example), then enable the Airflow DAGs:

- `s3_to_vertica_staging`
- `staging_to_dwh_global_metrics`

Backfill example:

```bash
airflow dags backfill s3_to_vertica_staging -s 2022-10-01 -e 2022-10-31 -y
airflow dags backfill staging_to_dwh_global_metrics -s 2022-10-01 -e 2022-10-31 -y
```

## Key Engineering Concepts Demonstrated

- Object storage ingestion
- Vertica DDL and projections
- Chunked batch loading
- Daily Airflow orchestration
- DWH staging-to-mart processing
- Currency conversion
- Data quality guards with skipped empty dates

## Notes

Original CSV data, credentials, saved task pages, and dashboard screenshots are excluded. The screenshots were not included because the public repository uses English-only documentation and avoids environment-specific UI artifacts.
