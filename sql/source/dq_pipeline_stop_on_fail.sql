-- =====================================================================
-- Week 10 Day 1 · EXTRA — make the pipeline stop on ANY failure
-- ---------------------------------------------------------------------
-- What this script builds (run PART 1 once):
--   public.run_pipeline_strict()   same gates as run_pipeline(), plus
--                                  a failed dw load raises instead of
--                                  only printing a status
--
-- Requires: dq_pipeline_checks.sql PART 1 already built
--           (staging.dq_results, staging.dq_checks, staging.run_dq_checks)
--
-- DBeaver: keep AUTO-COMMIT ON. Run each DEMO block as a script (Alt+X)
-- with Error handling = "Stop" so the script halts at the exception.
-- NOTE: inside one CALL the exception always aborts the procedure —
-- the client setting only matters for the statements after the CALL.
-- =====================================================================


-- =====================================================================
-- PART 1 · BUILD (run once)
-- =====================================================================

-- Same shape as public.run_pipeline(), plus one change:
--   dw.run_dw_load catches its own errors and returns 'failed: ...'
--   instead of raising. run_pipeline() only prints that status and walks
--   into Gate 2 — which can even PASS, because the rolled-back dw still
--   matches staging counts. Here we turn the status into a real stop.
CREATE OR REPLACE PROCEDURE public.run_pipeline_strict()
LANGUAGE plpgsql AS $$
DECLARE
  v_status TEXT;
BEGIN
  -- raw -> staging
  TRUNCATE staging.order_items;
  CALL staging.load_order_items();

  -- GATE 1: a failed 'error' check raises here -> dw is never touched
  CALL staging.run_dq_checks('staging');

  -- staging -> dw
  CALL dw.run_dw_load(v_status);
  RAISE NOTICE 'dw load status: %', v_status;

  COMMIT;   -- keep the etl_log 'failed' row, even though we stop below

  -- NEW: a failed dw load stops the run instead of falling into Gate 2
  IF v_status <> 'success' THEN
    RAISE EXCEPTION 'pipeline stopped: %', v_status;
  END IF;

  -- GATE 2
  CALL staging.run_dq_checks('dw');
END $$;


-- =====================================================================
-- PART 2 · WHY YOUR BREAK DID NOT STOP THE PIPELINE
-- ---------------------------------------------------------------------
-- run_pipeline() truncates and reloads staging.order_items BEFORE
-- Gate 1, so rows you insert into staging by hand are wiped out and
-- the gate sees clean data. To watch the pipeline actually stop, the
-- bad data must survive the reload — break something the pipeline does
-- NOT reload.
-- =====================================================================


-- ---------------------------------------------------------------------
-- DEMO 1 · Orphan items: Gate 1 stops the run before dw
-- ---------------------------------------------------------------------
-- run_pipeline() only reloads staging.order_items. staging.orders is
-- left alone, so deleting an order leaves orphan items behind even
-- after the reload.

-- Remember the time of the last dw load
SELECT MAX(started_at) AS last_dw_load_before FROM staging.etl_log;

-- BREAK: every item of this order becomes an orphan
DELETE FROM staging.orders
WHERE order_id = '00010242fe8c5a6d1ba2dd792cb16214';

CALL public.run_pipeline_strict();
-- RESULT: staging.order_items reloads fine (row count + grain PASS),
--         then Gate 1 fails:
--   ERROR: DQ staging checks failed: 3 items without an order=N
-- dw.run_dw_load is never reached.


-- ---------------------------------------------------------------------
-- DEMO 1 · Prove it (run these after the error)
-- ---------------------------------------------------------------------

-- 1. dw was NOT loaded: same time as before
SELECT MAX(started_at) AS last_dw_load_after FROM staging.etl_log;

-- 2. The evidence survived the error
SELECT check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result, checked_at
FROM staging.dq_results
ORDER BY dq_id DESC
LIMIT 5;


-- ---------------------------------------------------------------------
-- DEMO 1 · RESET · put the order back
-- ---------------------------------------------------------------------
CALL staging.load_orders();      -- rebuilds staging.orders from raw
CALL public.run_pipeline();      -- both gates pass again


-- ---------------------------------------------------------------------
-- DEMO 2 · A failed dw load also stops the run (the strict difference)
-- ---------------------------------------------------------------------
-- BREAK: rename a column dw.load_dw() inserts into
ALTER TABLE dw.fact_order_items RENAME COLUMN price TO price_tmp;

CALL public.run_pipeline_strict();
-- RESULT:
--   NOTICE: dw load status: failed: column "price" ... does not exist
--   ERROR:  pipeline stopped: failed: column "price" ... does not exist
-- Gate 2 is never reached; dw keeps its old data (the load rolled back).

-- Compare: CALL public.run_pipeline(); would only NOTICE the failed
-- status and continue into Gate 2 — and since the rolled-back dw still
-- matches staging row counts, Gate 2 could report PASS on bad evidence.

-- The failed run is still logged
SELECT step_name, status, rows_loaded, message
FROM staging.etl_log
ORDER BY log_id DESC
LIMIT 3;

-- RESET
ALTER TABLE dw.fact_order_items RENAME COLUMN price_tmp TO price;
CALL public.run_pipeline();      -- both gates pass again


-- ---------------------------------------------------------------------
-- CLEANUP (only if you dropped the staging PK for the earlier demo)
-- ---------------------------------------------------------------------
-- ALTER TABLE staging.order_items
--   ADD PRIMARY KEY (order_id, order_item_id);
