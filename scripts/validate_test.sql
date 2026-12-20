BEGIN;

-- 1. lab tables: empty them
TRUNCATE staging.orders_checked, staging.order_items_checked, dw.fact_order_items_checked;

-- 2. evidence tables: only rows from validate.py runs
DELETE FROM staging.orders_quarantine
WHERE run_id IN (SELECT run_id FROM staging.etl_log WHERE step_name = 'validate_orders_items');

DELETE FROM staging.order_items_quarantine
WHERE run_id IN (SELECT run_id FROM staging.etl_log WHERE step_name = 'validate_orders_items');

DELETE FROM staging.dq_results
WHERE run_id IN (SELECT run_id FROM staging.etl_log WHERE step_name = 'validate_orders_items');

-- 3. the run log last (step 2 needs its run_ids)
DELETE FROM staging.etl_log WHERE step_name = 'validate_orders_items';

COMMIT;

-- 4. check: every count should be 0
SELECT 'orders_checked' AS table_name, COUNT(*) AS n FROM staging.orders_checked
UNION ALL SELECT 'order_items_checked', COUNT(*) FROM staging.order_items_checked
UNION ALL SELECT 'fact_order_items_checked', COUNT(*) FROM dw.fact_order_items_checked
UNION ALL SELECT 'etl_log (validate)', COUNT(*) FROM staging.etl_log
WHERE step_name = 'validate_orders_items';