-- =====================================================================
-- TEST SCRIPT for the DQ gate:
--   staging.run_dq_checks() + public.run_pipeline_strict()
-- ---------------------------------------------------------------------
-- Requires: dq_pipeline_checks.sql      PART 1 (dq_results, dq_checks,
--                                       run_dq_checks, run_pipeline)
--           dq_pipeline_stop_on_fail.sql PART 1 (run_pipeline_strict)
--
-- Run one section at a time and compare with the EXPECT comments.
-- DBeaver: keep AUTO-COMMIT ON — the procedures use COMMIT.
-- =====================================================================


-- ---------------------------------------------------------------------
-- STEP 0 · baseline: everything clean, remember the last dw load
-- ---------------------------------------------------------------------
SELECT check_name, stage, bad_rows, passed
FROM staging.dq_checks;                      -- EXPECT: every row passed = true

SELECT MAX(started_at) AS last_dw_load_baseline FROM staging.etl_log;


-- ---------------------------------------------------------------------
-- TC1 · clean run -> both gates pass
-- ---------------------------------------------------------------------
CALL public.run_pipeline_strict();
-- EXPECT notices:
--   staging.order_items: 112650 rows loaded
--   DQ staging checks passed (run ...)
--   dw load status: success
--   DQ dw checks passed (run ...)


-- ---------------------------------------------------------------------
-- TC2 · a break that SURVIVES the staging reload -> Gate 1 stops before dw
--   run_pipeline only reloads staging.order_items — staging.orders is
--   left alone, so deleting an order leaves orphan items even after
--   the reload. (Hand-inserted dupes in order_items get truncated away,
--   which is why the earlier manual test passed.)
-- ---------------------------------------------------------------------
SELECT MAX(started_at) AS dw_before_tc2 FROM staging.etl_log;

-- BREAK: every item of this order becomes an orphan
DELETE FROM staging.orders
WHERE order_id = '00010242fe8c5a6d1ba2dd792cb16214';

-- prove the gate will see it BEFORE calling the pipeline
SELECT check_name, bad_rows, passed
FROM staging.dq_checks WHERE stage = 'staging';
-- EXPECT: '3 items without an order' -> bad_rows > 0, passed = false

CALL public.run_pipeline_strict();
-- EXPECT: ERROR: DQ staging checks failed: 3 items without an order=N
--   -> dw.run_dw_load inside the procedure was never reached

-- PROOF 1: dw was not loaded -> same timestamp as dw_before_tc2
SELECT MAX(started_at) AS dw_after_tc2 FROM staging.etl_log;

-- PROOF 2: the evidence survived the error -> SCREENSHOT (FAIL run)
SELECT check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result, checked_at
FROM staging.dq_results
ORDER BY dq_id DESC LIMIT 5;

-- RESET TC2 (run_pipeline only reloads order_items, so fix orders first)
CALL staging.load_orders();
CALL public.run_pipeline();                  -- EXPECT: both gates pass


-- ---------------------------------------------------------------------
-- TC3 · bad staging + manual gate -> then see what the gate prevents
--   This is the instructor's demo: the ERROR is the stop. The line
--   after it is what you must NOT run in production — we run it here
--   only to show what skipping the gate costs.
-- ---------------------------------------------------------------------
-- duplicates need the staging PK out of the way first
ALTER TABLE staging.order_items DROP CONSTRAINT IF EXISTS order_items_pkey;

INSERT INTO staging.order_items
SELECT * FROM staging.order_items
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');

CALL staging.run_dq_checks('staging');
-- EXPECT: ERROR: DQ staging checks failed:
--           1 row count: raw = staging=3; 2 unique grain=3
-- >>> THE GATE STOPPED. In a real pipeline nothing below runs. <<<

-- what the gate protects against: the fact PK is the crude backstop
CALL dw.run_dw_load(NULL);
-- EXPECT status: failed: duplicate key value violates unique
--                constraint "fact_order_items_pkey"  (whole load rolls
--                back — dw keeps its old data)

SELECT step_name, status, message
FROM staging.etl_log ORDER BY log_id DESC LIMIT 1;   -- EXPECT: failed

-- RESET TC3: the pipeline wipes the dupes, then the PK can go back
CALL public.run_pipeline();                          -- EXPECT: both gates pass

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
                 WHERE conname = 'order_items_pkey'
                   AND conrelid = 'staging.order_items'::regclass) THEN
    ALTER TABLE staging.order_items
      ADD CONSTRAINT order_items_pkey PRIMARY KEY (order_id, order_item_id);
  END IF;
END $$;


-- ---------------------------------------------------------------------
-- TC4 · the dw load itself fails -> strict stops before Gate 2
--   run_dw_load swallows errors into a status string; plain
--   run_pipeline would only NOTICE it — and Gate 2 can even pass,
--   because the rolled-back dw still matches staging counts.
--   run_pipeline_strict raises instead.
-- ---------------------------------------------------------------------
-- BREAK: rename a column dw.load_dw() inserts into
ALTER TABLE dw.fact_order_items RENAME COLUMN price TO price_tmp;

CALL public.run_pipeline_strict();
-- EXPECT:
--   NOTICE: dw load status: failed: column "price" of relation
--           "fact_order_items" does not exist
--   ERROR:  pipeline stopped: failed: column "price" ...
--   -> Gate 2 never ran

-- PROOF 1: the failed load is logged (kept by the COMMIT in strict)
SELECT step_name, status, message
FROM staging.etl_log ORDER BY log_id DESC LIMIT 1;   -- EXPECT: failed

-- PROOF 2: no dw-stage results were written for this run
--   (the 5 newest rows are all staging checks of the failed run)
SELECT check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result
FROM staging.dq_results
ORDER BY dq_id DESC LIMIT 5;

-- RESET TC4
ALTER TABLE dw.fact_order_items RENAME COLUMN price_tmp TO price;
CALL public.run_pipeline();                          -- EXPECT: both gates pass


-- ---------------------------------------------------------------------
-- FINAL · sanity: clean state restored -> SCREENSHOT (PASS run)
-- ---------------------------------------------------------------------
SELECT check_name, stage, bad_rows, passed
FROM staging.dq_checks;                      -- EXPECT: every row passed = true

SELECT step_name, status, rows_loaded
FROM staging.etl_log ORDER BY log_id DESC LIMIT 3;
