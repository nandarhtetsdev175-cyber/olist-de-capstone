-- =====================================================================
-- Week 10 Day 1 · Slide 13 demo: "Five checks, one pattern"
-- ---------------------------------------------------------------------
-- Slide 6 showed five ways bad data gets in with no error.
-- This file shows the CHECKS that catch them.
--
-- The pattern (one rule for every check):
--   each check is a query that returns bad_rows
--   bad_rows = 0  -> PASS
--   bad_rows > 0  -> FAIL
--
-- Part A: create the five checks and run them on clean data (all PASS)
-- Part B: break the data again (like slide 6) and watch a check FAIL
--
-- Run one block at a time. Never skip the RESET at the end of a demo.
-- =====================================================================


-- =====================================================================
-- PART A · THE FIVE CHECKS
-- =====================================================================

-- Start clean: rebuild staging from raw, then load dw
TRUNCATE staging.order_items;
CALL staging.load_order_items();
CALL dw.run_dw_load(NULL);

-- All five checks in one view. Each row = one check.
CREATE OR REPLACE TEMP VIEW dq_checks AS
WITH checks AS (

  -- CHECK 1 · ROW COUNT
  SELECT '1 row count: raw = staging'     AS check_name,
         'staging.order_items'            AS table_name,
         'error'                          AS severity,
         ABS((SELECT COUNT(*) FROM raw.order_items)
           - (SELECT COUNT(*) FROM staging.order_items)) AS bad_rows
  UNION ALL
  SELECT '1 row count: staging = dw', 'dw.fact_order_items', 'error',
         ABS((SELECT COUNT(*) FROM staging.order_items)
           - (SELECT COUNT(*) FROM dw.fact_order_items))

  -- CHECK 2 · UNIQUENESS
  UNION ALL
  SELECT '2 unique grain', 'staging.order_items', 'error',
         (SELECT COUNT(*) - COUNT(DISTINCT (order_id, order_item_id))
          FROM staging.order_items)

  -- CHECK 3 · REFERENTIAL INTEGRITY
  UNION ALL
  SELECT '3 items without an order', 'staging.order_items', 'error',
         (SELECT COUNT(*)
          FROM staging.order_items i
          LEFT JOIN staging.orders o ON o.order_id = i.order_id
          WHERE o.order_id IS NULL)
  UNION ALL
  SELECT '3 unknown product or seller', 'dw.fact_order_items', 'error',
         (SELECT COUNT(*) FROM dw.fact_order_items
          WHERE product_key = -1 OR seller_key = -1)

  -- CHECK 4 · FRESHNESS
  UNION ALL
  SELECT '4 good load in last 26 hours', 'staging.etl_log', 'error',
         (SELECT CASE WHEN MAX(started_at) IS NULL
                        OR MAX(started_at) < NOW() - INTERVAL '26 hours'
                      THEN 1 ELSE 0 END
          FROM staging.etl_log
          WHERE UPPER(status) = 'SUCCESS' AND rows_loaded > 0)

  -- CHECK 5 · ACCEPTED RANGE
  UNION ALL
  SELECT '5 price between 0.01 and 10000', 'staging.order_items', 'warn',
         (SELECT COUNT(*) FROM staging.order_items
          WHERE price IS NULL OR price <= 0 OR price > 10000)
  UNION ALL
  SELECT '5 order_status in allowed list', 'staging.orders', 'warn',
         (SELECT COUNT(*) FROM staging.orders
          WHERE order_status NOT IN ('created', 'approved', 'invoiced',
                'processing', 'shipped', 'delivered', 'canceled', 'unavailable'))
)
SELECT check_name, table_name, severity, bad_rows,
       bad_rows = 0 AS passed          -- same meaning as the table's column
FROM checks;

-- Run all checks on clean data
SELECT * FROM dq_checks;
-- RESULT: every row says PASS.
-- SAY: "Same pattern every time: count the bad rows. 0 means pass."


-- =====================================================================
-- PART B · BREAK THE DATA, WATCH A CHECK FAIL
-- =====================================================================

-- ---------------------------------------------------------------------
-- DEMO 1 · Silent nulls  ->  caught by CHECK 5 and CHECK 3
-- ---------------------------------------------------------------------
-- BREAK
UPDATE staging.order_items
SET price = NULL, seller_id = NULL
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');
-- LOAD
CALL dw.run_dw_load(NULL);
-- CHECK
SELECT * FROM dq_checks WHERE result = 'FAIL';
-- RESULT: '5 price ...' FAIL (NULL prices)
--         '3 unknown product or seller' FAIL (seller_key = -1)
-- SAY: "On slide 6 nothing went red. Now two checks do."

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();
CALL dw.run_dw_load(NULL);


-- ---------------------------------------------------------------------
-- DEMO 2 · Duplicate keys  ->  caught by CHECK 2 and CHECK 1
-- ---------------------------------------------------------------------
-- BREAK
INSERT INTO staging.order_items
SELECT * FROM staging.order_items;
-- (If this errors with "duplicate key", staging has a PRIMARY KEY:
--  the key itself is a check. Skip to RESET.)

-- CHECK (no need to load dw: the problem is already in staging)
SELECT * FROM dq_checks WHERE result = 'FAIL';
-- RESULT: '2 unique grain in staging' FAIL
--         '1 row count: raw = staging' FAIL
--         '1 row count: staging = dw'  FAIL (staging is now double)
-- SAY: "We caught it BEFORE the dw load. That is the best place."

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();


-- ---------------------------------------------------------------------
-- DEMO 3 · Half a file  ->  caught by CHECK 1 (raw = staging)
-- ---------------------------------------------------------------------
-- BREAK
DELETE FROM staging.order_items
WHERE order_id >= '8';
-- LOAD
CALL dw.run_dw_load(NULL);
-- CHECK
SELECT * FROM dq_checks WHERE result = 'FAIL';
-- RESULT: '1 row count: raw = staging' FAIL
--         '1 row count: staging = dw' still PASS (both are half!)
-- SAY: "Comparing staging with dw is not enough. Compare with the source."

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();
CALL dw.run_dw_load(NULL);


-- ---------------------------------------------------------------------
-- DEMO 4 · Unit mismatch (centavos)  ->  caught by CHECK 5
-- ---------------------------------------------------------------------
-- BREAK
UPDATE staging.order_items
SET price = price * 100
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');
-- CHECK
SELECT * FROM dq_checks WHERE result = 'FAIL';
-- RESULT: '5 price between 0.01 and 10000' FAIL
-- ASK: "We broke 3 items. Why does the check find fewer?"
--      -> an item under 100 reais stays under 10,000 after x100
--         (58.90 -> 5,890). A range check catches most unit
--         mistakes, not all of them.

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();


-- ---------------------------------------------------------------------
-- DEMO 5 · Freshness  ->  CHECK 4
-- ---------------------------------------------------------------------
-- We cannot wait 26 hours in class, so ask a stricter question:
-- "Was there a good load in the last 1 minute?"
SELECT CASE WHEN MAX(started_at) IS NULL
              OR MAX(started_at) < NOW() - INTERVAL '1 minute'
            THEN 'FAIL' ELSE 'PASS' END AS fresh_last_minute,
       MAX(started_at) AS last_good_load
FROM staging.etl_log
WHERE UPPER(status) = 'SUCCESS' AND rows_loaded > 0;
-- RESULT: FAIL if your last load was more than a minute ago.
-- Then run CALL dw.run_dw_load(NULL); and the same query -> PASS.
-- SAY: "In production the job runs daily, so we allow 26 hours."


-- =====================================================================
-- FINISH · everything is clean again
-- =====================================================================
CALL dw.run_dw_load(NULL);
SELECT * FROM dq_checks;
-- RESULT: all PASS.
-- SAY: "Next: store these results in staging.dq_results,
--       and make a FAIL stop the pipeline (RAISE EXCEPTION)."
