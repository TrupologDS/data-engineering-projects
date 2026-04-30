CREATE TABLE IF NOT EXISTS __SCHEMA_PREFIX____STAGING.transactions (
    operation_id UUID NOT NULL,
    account_number_from INT,
    account_number_to INT,
    currency_code INT,
    country VARCHAR(64),
    status VARCHAR(32),
    transaction_type VARCHAR(64),
    amount NUMERIC(18,0),
    transaction_dt TIMESTAMP,
    CONSTRAINT pk_stg_transactions PRIMARY KEY (operation_id)
)
SEGMENTED BY HASH(DATE(transaction_dt), operation_id) ALL NODES
PARTITION BY DATE(transaction_dt);

CREATE PROJECTION IF NOT EXISTS __SCHEMA_PREFIX____STAGING.transactions_prj AS
SELECT
    operation_id,
    account_number_from,
    account_number_to,
    currency_code,
    country,
    status,
    transaction_type,
    amount,
    transaction_dt
FROM __SCHEMA_PREFIX____STAGING.transactions
ORDER BY transaction_dt, operation_id
SEGMENTED BY HASH(DATE(transaction_dt), operation_id) ALL NODES;

CREATE TABLE IF NOT EXISTS __SCHEMA_PREFIX____STAGING.currencies (
    date_update DATE NOT NULL,
    currency_code INT NOT NULL,
    currency_code_with INT NOT NULL,
    currency_with_div NUMERIC(18,6) NOT NULL,
    CONSTRAINT pk_stg_currencies PRIMARY KEY (date_update, currency_code, currency_code_with)
)
SEGMENTED BY HASH(date_update, currency_code, currency_code_with) ALL NODES
PARTITION BY date_update;

CREATE PROJECTION IF NOT EXISTS __SCHEMA_PREFIX____STAGING.currencies_prj AS
SELECT
    date_update,
    currency_code,
    currency_code_with,
    currency_with_div
FROM __SCHEMA_PREFIX____STAGING.currencies
ORDER BY date_update, currency_code, currency_code_with
SEGMENTED BY HASH(date_update, currency_code, currency_code_with) ALL NODES;

CREATE TABLE IF NOT EXISTS __SCHEMA_PREFIX____DWH.global_metrics (
    date_update DATE NOT NULL,
    currency_from INT NOT NULL,
    amount_total NUMERIC(18,2),
    cnt_transactions INT,
    avg_transactions_per_account NUMERIC(18,6),
    cnt_accounts_make_transactions INT,
    CONSTRAINT pk_global_metrics PRIMARY KEY (date_update, currency_from)
)
SEGMENTED BY HASH(date_update, currency_from) ALL NODES
PARTITION BY date_update;

CREATE PROJECTION IF NOT EXISTS __SCHEMA_PREFIX____DWH.global_metrics_prj AS
SELECT
    date_update,
    currency_from,
    amount_total,
    cnt_transactions,
    avg_transactions_per_account,
    cnt_accounts_make_transactions
FROM __SCHEMA_PREFIX____DWH.global_metrics
ORDER BY date_update, currency_from
SEGMENTED BY HASH(date_update, currency_from) ALL NODES;
