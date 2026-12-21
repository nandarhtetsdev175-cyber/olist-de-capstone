-- =====================================================================
-- Week 10 Day 1 · EXTRA — a pipeline that trusts staging AS-IS
-- ---------------------------------------------------------------------
-- What this script builds (run PART 1 once):
--   public.run_pipeline_from_staging()  like run_pipeline(), but it does
--      NOT truncate/reload staging.order_items first. Gate 1 checks
--      staging exactly as it is right now — so rows you inserted by
--      hand reach the gate and can stop the run.
--
-- Why run_pipeline() reloads first (not a bug — a design choice):
--   it makes the pipeline re-runnable and self-healing: every run
--   rebuilds staging from raw, the source of truth. The price: it can
--   never see manual inserts — they are wiped before the gate.
--   This variant trades self-healing for "check what is actually there".
--
-- Requires: dq_pipeline_checks.sql PART 1 already built
--           (staging.dq_results, staging.dq_checks,
--            staging.run_dq_checks, public.run_pipeline)
--
-- DBeaver: keep AUTO-COMMIT ON — run_dq_checks uses COMMIT.
-- =====================================================================


-- =====================================================================
-- PART 1 · BUILD (run once)
-- =====================================================================
CREATE OR REPLACE PROCEDURE public.run_pipeline_from_staging()
LANGUAGE plpgsql AS $$
DECLARE
  v_status TEXT;
BEGIN
  -- NO TRUNCATE, NO reload: Gate 1 checks staging as it stands
  CALL staging.run_dq_checks('staging');

  -- staging -> dw
  CALL dw.run_dw_load(v_status);
  RAISE NOTICE 'dw load status: %', v_status;

  -- GATE 2
  CALL staging.run_dq_checks('dw');
END $$;


-- =====================================================================
-- PART 2 · DEMO — insert 3 bad rows into staging, watch the gate stop it
-- ---------------------------------------------------------------------
-- Run these statements one at a time.
-- =====================================================================

-- remember the last dw load
SELECT MAX(started_at) AS dw_load_before FROM staging.etl_log;

-- BREAK: 3 duplicate records into staging.order_items
--   (staging.order_items currently has no PK, so the insert succeeds;
--   with a PK this INSERT itself would already fail)
INSERT INTO staging.order_items
SELECT * FROM staging.order_items
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');

-- optional: prove the gate will see them BEFORE calling
SELECT check_name, bad_rows, passed
FROM staging.dq_checks WHERE stage = 'staging';
-- EXPECT: '1 row count: raw = staging' = 3, '2 unique grain' = 3

-- RUN: the gate fails on YOUR rows — dw is never touched
CALL public.run_pipeline_from_staging();
-- EXPECT: ERROR: DQ staging checks failed:
--           1 row count: raw = staging=3; 2 unique grain=3

-- PROOF: dw was not loaded -> same timestamp as before
SELECT MAX(started_at) AS dw_load_after FROM staging.etl_log;

SELECT check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result, checked_at
FROM staging.dq_results
ORDER BY dq_id DESC LIMIT 5;


-- =====================================================================
-- RESET · clean data again
-- ---------------------------------------------------------------------
-- This variant cannot self-heal (no reload) — call the full pipeline.
-- =====================================================================
CALL public.run_pipeline();
-- EXPECT: both gates pass again


-- =====================================================================
-- NOTE — what you give up
-- ---------------------------------------------------------------------
-- run_pipeline()            : reloads staging -> ignores manual tampering,
--                             but always rebuilds from raw (self-healing)
-- run_pipeline_from_staging(): trusts staging  -> catches manual tampering,
--                             but a bad staging table stays bad until you
--                             fix it yourself (no reload to rescue you)
-- =====================================================================
