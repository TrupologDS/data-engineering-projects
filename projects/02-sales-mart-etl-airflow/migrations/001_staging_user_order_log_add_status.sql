BEGIN;

ALTER TABLE IF EXISTS staging.user_order_log
  ADD COLUMN IF NOT EXISTS status text;

ALTER TABLE IF EXISTS staging.user_order_log
  ALTER COLUMN status SET DEFAULT 'shipped';

UPDATE staging.user_order_log
  SET status = 'shipped'
  WHERE status IS NULL;

ALTER TABLE IF EXISTS staging.user_order_log
  DROP CONSTRAINT IF EXISTS user_order_log_status_chk;

ALTER TABLE IF EXISTS staging.user_order_log
  ADD CONSTRAINT user_order_log_status_chk
  CHECK (lower(status) in ('shipped','refunded'));

COMMIT;