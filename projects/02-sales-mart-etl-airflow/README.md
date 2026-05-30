# Sales Mart ETL Orchestration with Airflow

## Overview

This project automates a PostgreSQL sales mart refresh with Apache Airflow. The DAG requests a daily increment from an HTTP API, downloads CSV data, loads it into staging, updates dimensions and facts, and builds a weekly customer retention mart.

## Business Problem

Sales analytics depends on regular data refreshes and consistent order-status handling. The reporting layer also needs a customer retention view that separates new, returning, and refunded customer behavior by product and week.

## Objective

Build an Airflow-driven ETL process that loads incremental sales data, applies required schema migrations, refreshes the mart layer, and updates retention metrics.

## Tech Stack

- Apache Airflow
- Python
- pandas
- PostgreSQL
- SQL
- HTTP API

## What I Built

- Airflow DAG `sales_mart` with explicit task dependencies.
- API workflow for report generation, report polling, and daily increment lookup.
- CSV download and pandas-based staging load into PostgreSQL.
- Staging cleanup for the processed business date.
- SQL migrations for order status support and customer retention structures.
- Mart refresh SQL for city, customer, item, sales fact, and weekly retention metrics.

## Architecture / Data Flow

```mermaid
flowchart LR
    API[HTTP API] --> CSV[Daily CSV increment]
    CSV --> STG[staging.user_order_log]
    STG --> DIMS[Dimension SQL updates]
    DIMS --> SALES[mart.f_sales]
    SALES --> RET[mart.f_customer_retention]
    Migrations[Schema migrations] --> STG
    Migrations --> SALES
    Migrations --> RET
```

## Repository Structure

```text
dags/
  sales_mart.py
migrations/
  001_staging_user_order_log_add_status.sql
  002_mart_f_sales_add_status.sql
  003_mart_f_customer_retention_create.sql
sql/
  01_mart_d_city.sql
  02_mart_d_customer.sql
  03_mart_d_item.sql
  04_mart_f_sales.sql
  05_mart_f_customer_retention_upsert.sql
```

## How to Run

This project expects an Airflow environment with:

- HTTP connection `http_conn_id` where `host` points to the source API and `extra` contains `api_key`.
- PostgreSQL connection `postgresql_de`.
- Optional environment variables `SALES_API_NICKNAME` and `SALES_API_COHORT` if the source API requires them.

Place the project folder where Airflow can access the DAG, migrations, and SQL files, then enable the `sales_mart` DAG.

## Key Engineering Concepts Demonstrated

- Airflow orchestration
- Incremental API ingestion
- PostgreSQL staging and mart layers
- Schema migrations
- Dimensional marts
- Weekly customer retention aggregation
- Idempotent date cleanup before reload

## Notes

Credentials, API keys, original container instructions, and source data are excluded. The DAG keeps the original project logic but uses public-safe sample values for personal API identifiers.
