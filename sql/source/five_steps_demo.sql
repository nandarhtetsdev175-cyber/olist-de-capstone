-- =====================================================================
-- Week 10 Day 1 · Slide 6 demo: "Five ways good code loads bad data"
-- ---------------------------------------------------------------------
-- What this file does
--   We pretend the source sends us bad data, five different ways.
--   Each time we run our NORMAL load and look at the dashboard numbers.
--   The load always says SUCCESS. The numbers are wrong.
--
-- This is NOT a data quality check, and NOT a test.
--   It only shows the problems. The checks that catch them come next.
--
-- Every step has the same 5 parts:
--   STORY  -> what happened at the source
--   BREAK  -> we damage staging on purpose
--   LOAD   -> we run our normal dw load
--   LOOK   -> we compare the dashboard with the truth
--   RESET  -> we rebuild staging from raw (raw is never touched)
--
-- Run one block at a time. Never skip the RESET at the end of a step.
-- =====================================================================


-- =====================================================================
-- STEP 0 · BEFORE WE START: save the correct numbers
-- =====================================================================

-- Start clean: rebuild staging from raw, then load dw
-- (every RESET below does the same, so truth and RESET always match)
TRUNCATE staging.order_items;
CALL staging.load_order_items();
CALL dw.run_dw_load(NULL);

-- "truth" = the correct numbers, saved before we break anything
DROP VIEW  IF EXISTS compare;
DROP TABLE IF EXISTS truth;
CREATE TEMP TABLE truth AS
SELECT COUNT(*)              AS rows,
       SUM(price)            AS revenue,
       ROUND(AVG(price), 2)  AS avg_price
FROM dw.fact_order_items;

-- "compare" = truth next to what the dashboard shows right now
CREATE TEMP VIEW compare AS
SELECT 'truth' AS shown, * FROM truth
UNION ALL
SELECT 'dashboard', COUNT(*), SUM(price), ROUND(AVG(price), 2)
FROM dw.fact_order_items;

SELECT * FROM compare;
-- SAY: "Both rows are the same. Remember these numbers."


-- =====================================================================
-- STEP 1 · SCHEMA DRIFT — the source changes a column
-- =====================================================================

-- ---- 1a. The column is RENAMED --------------------------------------
-- STORY: the source renames price to item_price.

-- BREAK
ALTER TABLE staging.order_items RENAME COLUMN price TO item_price;

-- LOAD
CALL dw.run_dw_load(NULL);
-- RESULT: ERROR — column "price" does not exist.
-- SAY: "This is the LUCKY case. The load crashes, so everyone notices."

-- RESET
ALTER TABLE staging.order_items RENAME COLUMN item_price TO price;


-- ---- 1b. The column TYPE changes ------------------------------------
-- STORY: the source now sends price as Brazilian text: '59,90'.
--        Our cleaning code turns anything that is not a number into NULL
--        (like pandas to_numeric(errors='coerce')).

-- BREAK (part 1): price arrives as text with a comma
ALTER TABLE staging.order_items
  ALTER COLUMN price TYPE TEXT
  USING REPLACE(price::TEXT, '.', ',');

SELECT price FROM staging.order_items LIMIT 5;
-- SHOW: '58,90' — a comma, not a dot

-- BREAK (part 2): our "safe" cleaning step: not a number -> NULL
ALTER TABLE staging.order_items
  ALTER COLUMN price TYPE NUMERIC(10,2)
  USING CASE WHEN price ~ '^[0-9]+(\.[0-9]+)?$' THEN price::NUMERIC END;

-- LOAD
CALL dw.run_dw_load(NULL);

-- LOOK
SELECT * FROM compare;
-- RESULT: same number of rows, revenue and avg_price are EMPTY.
-- ASK: "Did anything go red?" -> No. The load said SUCCESS.

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();


-- =====================================================================
-- STEP 2 · SILENT NULLS — some values go missing
-- =====================================================================
-- STORY: an upstream bug loses price and seller_id for three orders.

-- BREAK
UPDATE staging.order_items
SET price = NULL, seller_id = NULL
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');

-- LOAD
CALL dw.run_dw_load(NULL);

-- LOOK
SELECT * FROM compare;
-- RESULT: row count is PERFECT, revenue is a little LOWER.

-- How to find it: COUNT(*) counts rows, COUNT(price) skips NULLs
SELECT COUNT(*)                AS total_rows,
       COUNT(*) - COUNT(price) AS null_price
FROM dw.fact_order_items;

-- Missing seller -> the lookup fails -> seller_key = -1
SELECT COUNT(*) AS unknown_seller
FROM dw.fact_order_items
WHERE seller_key = -1;
-- SAY: "No error anywhere. SUM and AVG quietly skip NULLs."

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();


-- =====================================================================
-- STEP 3 · DUPLICATE KEYS — the same rows arrive twice
-- =====================================================================
-- STORY: the staging job is retried after a timeout. It uses a plain INSERT.

SELECT COUNT(*) AS rows_before FROM staging.order_items;

-- BREAK
INSERT INTO staging.order_items
SELECT * FROM staging.order_items;
-- If this gives "duplicate key value": staging has a PRIMARY KEY.
-- SAY: "Good — the key stopped it." Then go to RESET.

-- LOOK at staging: every row is there twice
SELECT COUNT(*)              AS rows_after,
       SUM(price)            AS revenue,
       ROUND(AVG(price), 2)  AS avg_price
FROM staging.order_items;
-- RESULT: rows x2, revenue x2, but AVG price is EXACTLY the same.
-- ASK: "If your report only shows the average price, would you notice?"

-- LOAD
CALL dw.run_dw_load(NULL);
-- Watch what happens:
--   ERROR duplicate key -> dw's PRIMARY KEY (= the grain) protected us
--   SUCCESS             -> the load hid the duplicates (e.g. ON CONFLICT)

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();


-- =====================================================================
-- STEP 4 · UPSTREAM OUTAGE — only half the file arrives
-- =====================================================================
-- STORY: the export crashed half-way. We received about half the rows.

-- BREAK (order ids are hex: 0-9 a-f, so '8' and above is about half)
DELETE FROM staging.order_items
WHERE order_id >= '8';

-- LOAD
CALL dw.run_dw_load(NULL);

-- LOOK
SELECT * FROM compare;
-- RESULT: half the rows, half the revenue, but the average looks normal.

SELECT step_name, status, rows_loaded, started_at
FROM staging.etl_log
ORDER BY started_at DESC
LIMIT 5;
-- RESULT: status = SUCCESS.
-- SAY: "The outage is not our bug. Calling it SUCCESS is our bug."

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();


-- =====================================================================
-- STEP 5 · UNIT MISMATCH — the values are valid, the unit is wrong
-- =====================================================================

-- ---- 5a. Price in centavos instead of reais -------------------------
-- STORY: a new source sends price x100 (59.90 becomes 5990.00).

-- BREAK
UPDATE staging.order_items
SET price = price * 100
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');

-- LOAD
CALL dw.run_dw_load(NULL);

-- LOOK
SELECT * FROM compare;
-- RESULT: no NULLs, no duplicates, same row count — revenue is too HIGH.

-- How to find it: a range check (real Olist prices are under 7,000)
SELECT order_id, price
FROM dw.fact_order_items
WHERE price > 10000;

-- RESET
TRUNCATE staging.order_items;
CALL staging.load_order_items();


-- ---- 5b. UTC time instead of Brazil time ----------------------------
-- STORY: a new source sends purchase time in UTC.
--        Brazil is 3 hours behind UTC, so every time moves +3 hours.

-- Which orders change DATE? Only orders placed after 21:00.
SELECT order_id,
       purchase_ts                               AS brazil_time,
       purchase_ts + INTERVAL '3 hours'          AS utc_time,
       purchase_ts::DATE                         AS brazil_date,
       (purchase_ts + INTERVAL '3 hours')::DATE  AS utc_date
FROM staging.orders
WHERE purchase_ts::DATE <> (purchase_ts + INTERVAL '3 hours')::DATE
ORDER BY purchase_ts
LIMIT 10;

-- LOOK FIRST: the correct report — the 5 busiest days
SELECT d.full_date, COUNT(DISTINCT f.order_id) AS orders
FROM dw.fact_order_items f
JOIN dw.dim_date d ON d.date_key = f.purchase_date_key
GROUP BY d.full_date
ORDER BY orders DESC
LIMIT 5;

-- BREAK: every order arrives in UTC
UPDATE staging.orders
SET purchase_ts = purchase_ts + INTERVAL '3 hours';

-- LOAD
CALL dw.run_dw_load(NULL);

-- LOOK AGAIN: the same report
SELECT d.full_date, COUNT(DISTINCT f.order_id) AS orders
FROM dw.fact_order_items f
JOIN dw.dim_date d ON d.date_key = f.purchase_date_key
GROUP BY d.full_date
ORDER BY orders DESC
LIMIT 5;

SELECT * FROM compare;
-- RESULT: rows and revenue are PERFECT, but orders per day are different.
-- SAY: "Every check on counts and totals passes. Only the dates are wrong."

-- RESET: move every time back 3 hours
UPDATE staging.orders
SET purchase_ts = purchase_ts - INTERVAL '3 hours';


-- =====================================================================
-- FINISH · put dw back and prove nothing is broken
-- =====================================================================
CALL dw.run_dw_load(NULL);

SELECT * FROM compare;
-- RESULT: dashboard = truth again.

SELECT step_name, status, rows_loaded, started_at
FROM staging.etl_log
ORDER BY started_at DESC
LIMIT 10;
-- SAY: "Look at the log. Every broken load says SUCCESS.
--       A pipeline must check the data, not just finish.
--       That is what we build this week."
