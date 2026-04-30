# Craft Market DWH and Customer Analytics Data Mart

## Overview

This project extends a PostgreSQL data warehouse for a handmade goods marketplace. It integrates several source-table layouts into a normalized DWH layer and builds a customer-focused monthly analytics data mart.

The data mart is designed for customer spend analysis, loyalty program planning, product recommendation inputs, and marketing campaign analysis.

## Business Problem

The marketplace added a new source system after acquiring another handmade-goods site. Business users needed the new source integrated into the existing warehouse and a customer-centric report that could support loyalty, recommendations, and marketing decisions.

## Objective

Load heterogeneous Craft Market source tables into DWH dimensions and facts, create a customer reporting data mart, and support incremental refreshes based on changed DWH records.

## Tech Stack

- PostgreSQL
- SQL

## What I Built

- Unified source tables from `source1`, `source2`, `source3`, and `external_source` into a common temporary structure.
- Upserted customer, craftsperson, and product dimensions.
- Upserted the order fact table with product, craftsperson, customer, dates, and status.
- Created `dwh.customer_report_datamart` and a load-date tracking table.
- Implemented incremental data mart logic that refreshes only changed customer/report-period combinations.
- Added supporting indexes for source-to-DWH matching and reporting access patterns.

## Architecture / Data Flow

```mermaid
flowchart LR
    S1[source1 wide table] --> TMP[tmp_sources]
    S2[source2 split tables] --> TMP
    S3[source3 normalized tables] --> TMP
    S4[external source tables] --> TMP
    TMP --> D1[dwh.d_customer]
    TMP --> D2[dwh.d_craftsman]
    TMP --> D3[dwh.d_product]
    D1 --> F[dwh.f_order]
    D2 --> F
    D3 --> F
    F --> M[dwh.customer_report_datamart]
    M --> L[dwh.load_dates_customer_report_datamart]
```

## Repository Structure

```text
sql/
  01_load_sources_to_dwh.sql
  02_create_customer_report_datamart.sql
  03_create_supporting_indexes.sql
  04_increment_customer_report_datamart.sql
```

## How to Run

Run the SQL scripts against a PostgreSQL database that already contains the expected `source1`, `source2`, `source3`, `external_source`, and `dwh` schemas.

```bash
psql "$DATABASE_URL" -f sql/01_load_sources_to_dwh.sql
psql "$DATABASE_URL" -f sql/02_create_customer_report_datamart.sql
psql "$DATABASE_URL" -f sql/03_create_supporting_indexes.sql
psql "$DATABASE_URL" -f sql/04_increment_customer_report_datamart.sql
```

The original source datasets are not included in this public repository.

## Key Engineering Concepts Demonstrated

- PostgreSQL DWH loading
- Dimension and fact table upserts
- Incremental data mart refresh
- Analytical SQL
- Window functions
- Percentile calculations
- Supporting indexes

## Notes

Original archives, saved task pages, and source data are intentionally excluded. The SQL assumes the warehouse schemas and source tables from the original project environment are available.
