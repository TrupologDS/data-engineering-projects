# Restaurant Promotion Streaming Service

## Overview

This project implements a Spark Structured Streaming service for restaurant promotion targeting. It reads active promotion events from Kafka, joins them with PostgreSQL subscriber data, writes notification events back to Kafka, and stores feedback placeholders in PostgreSQL.

## Business Problem

Restaurants need to notify only users who subscribed to them when short-lived promotions are active. The system must process campaign events quickly and enrich them with subscriber information before the push notification service consumes the output topic.

## Objective

Build a streaming application that filters active campaigns, joins them with restaurant subscribers, writes notification payloads to Kafka, and records rows for later feedback analysis.

## Tech Stack

- Spark Structured Streaming
- Python
- Kafka
- PostgreSQL
- SQL

## What I Built

- Kafka streaming reader for restaurant campaign messages.
- JSON schema parsing for campaign payloads.
- Time-window filter for currently active promotions.
- JDBC load of restaurant subscriber reference data from PostgreSQL.
- Stream-static join between campaigns and subscribers.
- `foreachBatch` sink that writes feedback rows to PostgreSQL and sends notification payloads to Kafka.
- PostgreSQL DDL for `subscribers_feedback`.

## Architecture / Data Flow

```mermaid
flowchart LR
    KafkaIn[Kafka promotion topic] --> Spark[Spark Structured Streaming]
    PostgresRef[PostgreSQL subscribers_restaurants] --> Spark
    Spark --> KafkaOut[Kafka notification topic]
    Spark --> Feedback[PostgreSQL subscribers_feedback]
```

## Repository Structure

```text
src/
  restaurant_subscribe_streaming_service.py
sql/
  01_create_subscribers_feedback.sql
.env.example
```

## How to Run

Create the PostgreSQL feedback table:

```bash
psql "$LOCAL_DATABASE_URL" -f sql/01_create_subscribers_feedback.sql
```

Set Kafka and PostgreSQL environment variables. See [.env.example](.env.example) for the full list. Then run:

```bash
spark-submit src/restaurant_subscribe_streaming_service.py
```

The original managed Kafka and PostgreSQL endpoints are not included. The service expects a SASL_SSL Kafka cluster and JDBC-accessible PostgreSQL databases.

## Key Engineering Concepts Demonstrated

- Spark Structured Streaming
- Kafka input and output topics
- Stream-static joins
- JDBC reads and writes
- Batch sink processing with `foreachBatch`
- Real-time campaign filtering

## Notes

Credentials, original topic names, and managed service endpoints were removed. Environment variables must be supplied for a real deployment.
