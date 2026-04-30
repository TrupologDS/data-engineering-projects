# Courier Settlement DWH

## Overview

This project extends a delivery-platform data warehouse with courier-service data. It loads courier API entities into STG, models courier and delivery data in DDS, enriches order entities, and builds a CDM mart for monthly courier settlement payouts.

## Business Problem

The business needs a reliable monthly payout report for couriers. The calculation must combine existing order data with courier-system deliveries, ratings, tips, and payout rules.

## Objective

Build a multi-layer DWH flow from source systems to a final courier ledger mart that calculates how much should be paid to each courier for a settlement month.

## Tech Stack

- Apache Airflow
- Python
- PostgreSQL
- MongoDB source connectors
- REST API ingestion
- SQL

## What I Built

- STG ingestion from courier API endpoints for couriers, restaurants, and deliveries.
- Existing order-system and bonus-system ingestion flows from MongoDB/PostgreSQL sources.
- DDS courier dimension with SCD2-style versioning.
- DDS delivery fact and order enrichment with courier references.
- CDM courier ledger mart with monthly payout rules based on order value, rating thresholds, and tips.
- Validation SQL for output row counts and payout consistency.

## Architecture / Data Flow

```mermaid
flowchart LR
    API[Courier API] --> STG1[stg.courier_api_*]
    Mongo[Order source / MongoDB] --> STG2[stg.ordersystem_*]
    Bonus[Bonus source / PostgreSQL] --> STG3[stg.bonussystem_*]
    STG1 --> DDS1[dds.dm_couriers]
    STG1 --> DDS2[dds.fct_deliveries]
    STG2 --> DDS3[dds.dm_orders and sales facts]
    STG3 --> DDS3
    DDS1 --> CDM[cdm.dm_courier_ledger]
    DDS2 --> CDM
    DDS3 --> CDM
```

## Repository Structure

```text
dags/
  courier_api_to_stg_dag.py
  dds_courier_system_dag.py
  cdm_courier_ledger_dag.py
  dds_users_dag.py
  order_system_orders_dag.py
  order_system_users_dag.py
  stg/
sql/
  ddl/
  validation/acceptance_checks.sql
docs/
requirements.txt
```

## How to Run

This project requires the original Airflow/PostgreSQL/MongoDB environment and configured Airflow connections:

- `PG_WAREHOUSE_CONNECTION`
- MongoDB connections used by the order-system DAGs
- Airflow variables for the courier API: `COURIER_API_BASE`, `COURIER_API_NICKNAME`, `COURIER_API_COHORT`, `COURIER_API_KEY`, and optionally `COURIER_API_PAGE_LIMIT`

Enable the STG DAGs first, then DDS DAGs, then the CDM courier ledger DAG. The original datasets and API credentials are not included.

## Key Engineering Concepts Demonstrated

- Multi-source DWH design
- STG, DDS, and CDM layering
- Incremental workflow cursors
- SCD2 dimension handling
- Fact table enrichment
- Courier payout data mart
- Data quality checks

## Notes

The original data sources, credentials, course archive, saved task page, and generated project dump are excluded. Some Airflow tasks depend on infrastructure that is not reproducible from this repository alone.
