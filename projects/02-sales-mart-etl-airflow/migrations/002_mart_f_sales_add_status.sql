BEGIN;

ALTER TABLE IF EXISTS mart.f_sales
  ADD COLUMN IF NOT EXISTS status text DEFAULT 'shipped';

ALTER TABLE IF EXISTS mart.f_sales
  DROP CONSTRAINT IF EXISTS f_sales_status_chk;

ALTER TABLE IF EXISTS mart.f_sales
  ADD CONSTRAINT f_sales_status_chk
  CHECK (lower(status) in ('shipped','refunded'));

COMMIT;