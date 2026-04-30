# Project Index

## 01. Craft Market DWH and Customer Analytics Data Mart

Builds a PostgreSQL warehouse flow for a handmade goods marketplace. The project integrates several source layouts into DWH dimensions and facts, then creates a customer-focused monthly reporting data mart for spend, platform revenue, order status counts, top categories, and top craftsperson logic.

Main technologies: PostgreSQL, SQL.

Key engineering highlights: heterogeneous source consolidation, dimension/fact upserts, incremental customer data mart refresh, supporting indexes, analytical SQL with window functions and percentiles.

Link: [projects/01-craft-market-dwh-customer-datamart](projects/01-craft-market-dwh-customer-datamart/)

## 02. Sales Mart ETL Orchestration with Airflow

Automates a sales mart pipeline that requests daily increments from an API, downloads CSV data, loads staging tables, refreshes dimensions and facts, and builds a weekly customer retention mart.

Main technologies: Airflow, Python, pandas, PostgreSQL, SQL.

Key engineering highlights: DAG orchestration, HTTP API ingestion, staging cleanup, schema migrations, dimensional mart updates, retention cohort aggregation.

Link: [projects/02-sales-mart-etl-airflow](projects/02-sales-mart-etl-airflow/)

## 03. Courier Settlement DWH

Extends a delivery-platform DWH with courier service data and a settlement mart. The project loads courier API data into STG, models courier and delivery entities in DDS, enriches existing order data, and calculates monthly courier payouts in CDM.

Main technologies: Airflow, Python, PostgreSQL, MongoDB, SQL.

Key engineering highlights: multi-source ingestion, STG/DDS/CDM layering, SCD2 courier dimension, incremental workflow cursors, payout rules, validation SQL.

Link: [projects/03-courier-settlement-dwh](projects/03-courier-settlement-dwh/)

## 04. Vertica Group Conversion Analytics

Loads social group activity from object storage into Vertica and extends a DWH model with a user-group activity link and authorization history satellite. The final view calculates conversion for the oldest groups by comparing users added to a group with users who later posted messages there.

Main technologies: Airflow, Python, Vertica, SQL, S3-compatible object storage.

Key engineering highlights: Vertica DDL, projections and segmentation, Data Vault-style modeling, S3 download workflow, analytical view, CSV export.

Link: [projects/04-vertica-group-conversion-analytics](projects/04-vertica-group-conversion-analytics/)

## 05. Geo Data Lake User Marts

Creates PySpark jobs for a geo analytics Data Lake. The pipeline assigns messages to cities by distance, builds user travel and home-city features, aggregates zone activity, and finds potential friend recommendations based on subscriptions and proximity.

Main technologies: PySpark, Airflow, HDFS, Parquet.

Key engineering highlights: Data Lake RAW/STG/MART layout, Haversine distance calculations, partitioned writes, daily Airflow orchestration, geospatial user analytics.

Link: [projects/05-geo-datalake-user-marts](projects/05-geo-datalake-user-marts/)

## 06. Restaurant Promotion Streaming Service

Implements a Spark Structured Streaming service that reads restaurant promotion events from Kafka, joins active campaigns with PostgreSQL subscriber data, writes notification events back to Kafka, and stores feedback placeholders in PostgreSQL.

Main technologies: Spark Structured Streaming, Kafka, PostgreSQL, Python, SQL.

Key engineering highlights: streaming ingestion, time-window filtering, JDBC reference joins, foreachBatch sink logic, Kafka output, feedback table design.

Link: [projects/06-restaurant-promotion-streaming-service](projects/06-restaurant-promotion-streaming-service/)

## 07. Kafka Order DDS/CDM Microservices

Implements two Python microservices for event-driven order analytics. The DDS service consumes staging order events, persists detailed entities in PostgreSQL, and publishes normalized DDS events; the CDM service consumes those events and updates order facts plus revenue marts.

Main technologies: Python, Flask, Kafka, PostgreSQL, Docker, Kubernetes.

Key engineering highlights: service separation, Kafka consumer/producer wrappers, manual offset commits, repository pattern, idempotent PostgreSQL writes, Docker Compose and Kubernetes deployment manifests.

Link: [projects/07-kafka-order-dds-cdm-microservices](projects/07-kafka-order-dds-cdm-microservices/)

## 08. Fintech Global Metrics DWH

Builds a Vertica-based financial metrics pipeline. Airflow loads currency and transaction files from object storage into staging tables, then creates a daily global metrics mart with transaction volume, transaction counts, average transactions per account, and active account counts.

Main technologies: Airflow, Python, pandas, boto3, Vertica, SQL.

Key engineering highlights: object storage ingestion, chunked CSV loading, Vertica COPY, date-bounded backfill, DWH mart aggregation, currency conversion logic.

Link: [projects/08-fintech-vertica-global-metrics](projects/08-fintech-vertica-global-metrics/)
