# Operations

## DAG Order

1. Run STG ingestion DAGs for order-system, bonus-system, and courier API data.
2. Run DDS DAGs to populate dimensions, facts, and enriched order entities.
3. Run `cdm_courier_ledger` to build the monthly courier payout mart.

## Main Outputs

- `stg.courier_api_couriers`
- `stg.courier_api_restaurants`
- `stg.courier_api_deliveries`
- `dds.dm_couriers`
- `dds.fct_deliveries`
- `cdm.dm_courier_ledger`

## Validation

Use `sql/validation/acceptance_checks.sql` after the mart is built. It checks output coverage and validates fee/reward formulas against the mart values.
