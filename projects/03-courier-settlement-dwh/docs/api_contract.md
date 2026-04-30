# Courier API Contract

The courier source is expected to expose paginated REST endpoints used by `dags/courier_api_to_stg_dag.py`.

## Endpoints

- `/couriers`: courier identifier and courier name.
- `/restaurants`: restaurant identifier and restaurant name.
- `/deliveries`: delivery identifier, order identifier, courier identifier, order timestamp, delivery timestamp, rating, tip amount, and address.

## Airflow Variables

- `COURIER_API_BASE`
- `COURIER_API_NICKNAME`
- `COURIER_API_COHORT`
- `COURIER_API_KEY`
- `COURIER_API_PAGE_LIMIT`

The public repository does not include API keys or the original private source data.
