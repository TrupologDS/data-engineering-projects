# Kafka Order DDS/CDM Microservices

## Overview

This project implements two Python microservices for an event-driven DWH pipeline. The DDS service consumes order events from Kafka, stores detailed entities in PostgreSQL, and publishes normalized DDS events; the CDM service consumes those DDS events and updates analytical facts and revenue marts.

## Business Problem

Order analytics needs a reliable event pipeline that separates detailed operational storage from customer-facing analytical marts. The services must process Kafka messages safely, persist data idempotently, and keep CDM marts up to date.

## Objective

Build deployable DDS and CDM services with Kafka consumers/producers, PostgreSQL repositories, Docker packaging, and Kubernetes manifests.

## Tech Stack

- Python
- Flask
- Kafka
- PostgreSQL
- Docker
- Kubernetes
- SQL

## What I Built

- `service_dds` for consuming staging order events and persisting DDS-layer data.
- `service_cdm` for consuming DDS events and updating CDM order facts and revenue marts.
- PostgreSQL DDL for DDS and CDM schemas.
- Kafka connector wrappers with manual offset commits.
- Health endpoints for service probes.
- Dockerfiles and Docker Compose for local container execution.
- Kubernetes Deployment and Service manifests with public-safe example image names.

## Architecture / Data Flow

```mermaid
flowchart LR
    STGTopic[Kafka stg-service-orders] --> DDS[service_dds]
    DDS --> PGDDS[(PostgreSQL dds schema)]
    DDS --> DDSTopic[Kafka dds-service-orders]
    DDSTopic --> CDM[service_cdm]
    CDM --> PGCDM[(PostgreSQL cdm schema)]
    PGCDM --> Marts[restaurant and user revenue marts]
```

## Repository Structure

```text
service_dds/
  Dockerfile
  src/
service_cdm/
  Dockerfile
  src/
sql/
  01_init_dds_cdm.sql
  02_cdm_order_facts.sql
k8s/
  deploy.yaml
docker-compose.yaml
.env.example
```

## How to Run

Create the PostgreSQL structures:

```bash
psql "$DATABASE_URL" -f sql/01_init_dds_cdm.sql
psql "$DATABASE_URL" -f sql/02_cdm_order_facts.sql
```

Create a `.env` file from [.env.example](.env.example), provide a Kafka CA certificate if your cluster requires one, then run locally:

```bash
docker compose up --build -d
curl -s localhost:5012/health
curl -s localhost:5013/health
```

For Kubernetes, build and push your own images, update `k8s/deploy.yaml`, create the referenced ConfigMap and Secret, and apply the manifest. The Dockerfiles accept an optional `CA_CERT_URL` build argument for downloading a Kafka CA certificate into `/crt/ca.pem`.

## Key Engineering Concepts Demonstrated

- Event-driven DWH services
- DDS and CDM separation
- Kafka consumer and producer integration
- Manual offset commit pattern
- Idempotent PostgreSQL writes
- Dockerized services
- Kubernetes deployment manifests

## Notes

The original `.env` file contained real managed Kafka and PostgreSQL credentials and was excluded. Container registry names were replaced with public-safe example names.
