-- =====================================================================
-- Week 10 Day 1 · Data quality checks inside the pipeline
-- ---------------------------------------------------------------------
-- What this script builds (run PART 1 once):
--   staging.dq_results       one row per check per run (the evidence)
--   staging.dq_checks        a view: every check, its layer and severity
--   staging.run_dq_checks()  saves the results, then STOPS on an error check
--   public.run_pipeline()    raw -> staging -> [checks] -> dw -> [checks]
--
-- PART 2 is the class demo: a clean run, then a broken run.
--
-- DBeaver: keep AUTO-COMMIT ON for this script. The procedures use
-- COMMIT, which is not allowed inside a manual transaction.
-- =====================================================================


-- =====================================================================
-- PART 1 · BUILD (run once)
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1.1 Results table: one row per check per run
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.dq_results (
  dq_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id     UUID,
  check_name TEXT NOT NULL,
  table_name TEXT NOT NULL,
  severity   TEXT NOT NULL CHECK (severity IN ('error', 'warn')),
  bad_rows   BIGINT NOT NULL,
  passed     BOOLEAN GENERATED ALWAYS AS (bad_rows = 0) STORED,
  checked_at TIMESTAMP DEFAULT now()
);


-- ---------------------------------------------------------------------
-- 1.2 The checks
--   stage    = when the check runs: 'staging' (before dw) or 'dw' (after)
--   severity = 'error' stops the pipeline, 'warn' is only recorded
--   bad_rows = 0 means PASS
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW staging.dq_checks AS
WITH checks AS (

  -- ===== run BEFORE the dw load =====

  -- ROW COUNT: did the whole file reach staging?
  SELECT 'staging'                    AS stage,
         '1 row count: raw = staging' AS check_name,
         'staging.order_items'        AS table_name,
         'error'                      AS severity,
         ABS((SELECT COUNT(*) FROM raw.order_items)
           - (SELECT COUNT(*) FROM staging.order_items)) AS bad_rows

  -- UNIQUENESS: one row per (order_id, order_item_id)
  UNION ALL
  SELECT 'staging', '2 unique grain', 'staging.order_items', 'error',
         (SELECT COUNT(*) - COUNT(DISTINCT (order_id, order_item_id))
          FROM staging.order_items)

  -- REFERENTIAL INTEGRITY: every item belongs to a real order
  UNION ALL
  SELECT 'staging', '3 items without an order', 'staging.order_items', 'error',
         (SELECT COUNT(*)
          FROM staging.order_items i
          LEFT JOIN staging.orders o ON o.order_id = i.order_id
          WHERE o.order_id IS NULL)

  -- ACCEPTED RANGE: plausible prices (warn: a few bad rows do not stop us)
  UNION ALL
  SELECT 'staging', '5 price between 0.01 and 10000', 'staging.order_items', 'warn',
         (SELECT COUNT(*) FROM staging.order_items
          WHERE price IS NULL OR price <= 0 OR price > 10000)

  -- ACCEPTED VALUES: known order statuses
  UNION ALL
  SELECT 'staging', '5 order_status in allowed list', 'staging.orders', 'warn',
         (SELECT COUNT(*) FROM staging.orders
          WHERE order_status NOT IN ('created', 'approved', 'invoiced',
                'processing', 'shipped', 'delivered', 'canceled', 'unavailable'))

  -- ===== run AFTER the dw load =====

  -- ROW COUNT: did every staging row reach dw?
  UNION ALL
  SELECT 'dw', '1 row count: staging = dw', 'dw.fact_order_items', 'error',
         ABS((SELECT COUNT(*) FROM staging.order_items)
           - (SELECT COUNT(*) FROM dw.fact_order_items))

  -- REFERENTIAL INTEGRITY: no broken lookups hidden behind -1
  UNION ALL
  SELECT 'dw', '3 unknown product or seller', 'dw.fact_order_items', 'error',
         (SELECT COUNT(*) FROM dw.fact_order_items
          WHERE product_key = -1 OR seller_key = -1)
)
SELECT stage, check_name, table_name, severity, bad_rows,
       bad_rows = 0 AS passed
FROM checks;


-- ---------------------------------------------------------------------
-- 1.3 Run the checks for one stage: save, then stop on error
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE staging.run_dq_checks(p_stage TEXT)
LANGUAGE plpgsql AS $$
DECLARE
  v_run_id UUID := gen_random_uuid();
  v_failed TEXT;
BEGIN
  -- 1. save every result for this stage
  INSERT INTO staging.dq_results (run_id, check_name, table_name, severity, bad_rows)
  SELECT v_run_id, check_name, table_name, severity, bad_rows
  FROM staging.dq_checks
  WHERE stage = p_stage;

  COMMIT;   -- keep the evidence, even if we stop below

  -- 2. collect every failed 'error' check into one message
  SELECT string_agg(check_name || '=' || bad_rows, '; ')
    INTO v_failed
    FROM staging.dq_results
   WHERE run_id = v_run_id
     AND severity = 'error'
     AND NOT passed;

  -- 3. fail loudly
  IF v_failed IS NOT NULL THEN
    RAISE EXCEPTION 'DQ % checks failed: %', p_stage, v_failed;
  END IF;

  RAISE NOTICE 'DQ % checks passed (run %)', p_stage, v_run_id;
END $$;


-- ---------------------------------------------------------------------
-- 1.4 The pipeline: a check gate between every layer
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE public.run_pipeline()
LANGUAGE plpgsql AS $$
DECLARE
  v_status TEXT;          -- use the same type as p_status
BEGIN
  -- raw -> staging
    TRUNCATE staging.order_items;
    CALL staging.load_order_items();

  -- GATE 1: stop here if staging is bad
  CALL staging.run_dq_checks('staging');

  -- staging -> dw (the procedure writes its status into v_status)
  CALL dw.run_dw_load(v_status);
  RAISE NOTICE 'dw load status: %', v_status;

  -- GATE 2: check the load itself
  CALL staging.run_dq_checks('dw');
END $$;


-- =====================================================================
-- PART 2 · CLASS DEMO
-- =====================================================================

-- ---------------------------------------------------------------------
-- DEMO 1 · A clean run
-- ---------------------------------------------------------------------
CALL public.run_pipeline();
-- RESULT (Output tab):
--   DQ staging checks passed (run ...)
--   DQ dw checks passed (run ...)

-- What the checks saw
SELECT check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result, checked_at
FROM staging.dq_results
ORDER BY dq_id DESC
LIMIT 7;


-- ---------------------------------------------------------------------
-- DEMO 2 · A bad staging load is stopped before dw
-- ---------------------------------------------------------------------
-- Run this block as a script (Alt+X).
-- DBeaver: Preferences > Editors > SQL Editor > SQL Processing >
--          Error handling = "Stop", so the script stops at the error.

-- Remember the time of the last dw load
SELECT MAX(started_at) AS last_dw_load_before FROM staging.etl_log;

-- BREAK: the staging load was retried, 3 rows arrive twice
INSERT INTO staging.order_items
SELECT * FROM staging.order_items
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');

-- The rest of the pipeline, step by step
CALL staging.run_dq_checks('staging');
-- RESULT: ERROR: DQ staging checks failed:
--         1 row count: raw = staging=3; 2 unique grain=3

CALL dw.run_dw_load(NULL);   -- never reached: the script stopped above


-- ---------------------------------------------------------------------
-- DEMO 2 · Prove it (run these after the error)
-- ---------------------------------------------------------------------

-- 1. dw was NOT loaded: same time as before
SELECT MAX(started_at) AS last_dw_load_after FROM staging.etl_log;

-- 2. The evidence survived the error
SELECT check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result, checked_at
FROM staging.dq_results
ORDER BY dq_id DESC
LIMIT 5;
-- SAY: "The pipeline stopped, dw still shows yesterday's correct data,
--       and dq_results tells us exactly why."


-- ---------------------------------------------------------------------
-- RESET · back to clean data
-- ---------------------------------------------------------------------
CALL public.run_pipeline();
-- RESULT: both gates pass again.

--ALTER TABLE staging.order_items DROP CONSTRAINT order_items_pkey;
--ALTER TABLE staging.order_items
   -- ADD CONSTRAINT order_items_pkey PRIMARY KEY (order_id, order_item_id);

   --SQL Error [P0001]: ERROR: DQ staging checks failed: 3 items without an order=1
 -- Where: PL/pgSQL function staging.run_dq_checks(text) line 24 at RAISE
--SQL statement "CALL staging.run_dq_checks('staging')"
--PL/pgSQL function run_pipeline_strict() line 10 at CALL
