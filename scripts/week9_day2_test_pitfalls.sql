/* =====================================================================
   Week 9 · Day 2 — Test watermark pitfalls 1 (late data) and 3 (> vs >=)
   ---------------------------------------------------------------------
   Uses 3 fake orders (test_late_1, test_tie_A, test_tie_B) placed just
   after the current watermark, so real data is not changed.
   Run each step in DBeaver (select the block, Ctrl+Enter), and run the
   Python script in the terminal when a step says so.

   Round 1: run every step with  scripts/week9_day2.py     → both bugs show
   Round 2: Step 9 (cleanup), then repeat with  week9_day2_v2.py → both fixed
   ===================================================================== */


-- =====================================================================
-- Step 0. Where is the watermark now?  (write it down)
-- =====================================================================
SELECT table_name, last_loaded_ts
FROM staging.etl_control
WHERE table_name = 'fact_order_items';


-- =====================================================================
-- PITFALL 1 — LATE DATA
-- =====================================================================

-- Step 1. A new order arrives, NOT delivered yet (delivered_customer_ts = NULL)
--         purchase_ts = watermark + 1 day
INSERT INTO staging.orders (order_id, customer_id, order_status,
                            purchase_ts, delivered_customer_ts, estimated_delivery_ts)
SELECT 'test_late_1',
       (SELECT customer_id FROM staging.customers ORDER BY customer_id LIMIT 1),
       'shipped',
       c.last_loaded_ts + INTERVAL '1 day',
       NULL,
       c.last_loaded_ts + INTERVAL '10 days'
FROM staging.etl_control c
WHERE c.table_name = 'fact_order_items';

INSERT INTO staging.order_items (order_id, order_item_id, product_id, seller_id, price, freight_value)
VALUES ('test_late_1', 1,
        (SELECT product_id FROM staging.products ORDER BY product_id LIMIT 1),
        (SELECT seller_id  FROM staging.sellers  ORDER BY seller_id  LIMIT 1),
        100.00, 10.00);

-- Step 2. TERMINAL: run the Python script
--         expected: loaded=1, watermark moves to the test_late_1 purchase time


-- Step 3. Check: delivered_date_key = -1 (correct for now: not delivered yet)
SELECT order_id, order_status, delivered_date_key
FROM dw.fact_order_items
WHERE order_id = 'test_late_1';


-- Step 4. LATE DATA: 5 days later the order is delivered — staging is updated,
--         but purchase_ts does not change (it is still at the watermark)
UPDATE staging.orders
SET order_status          = 'delivered',
    delivered_customer_ts = purchase_ts + INTERVAL '5 days'
WHERE order_id = 'test_late_1';

-- Step 5. TERMINAL: run the Python script again week9_day2.py 


-- Step 6. Check again
--   week9_day2.py     → still 'shipped' and -1   BUG: the update is never loaded
--   week9_day2_v2.py  → 'delivered' and a real date key   FIXED (lookback + upsert)
SELECT f.order_id,
       f.order_status                AS dw_status,
       o.order_status                AS staging_status,
       f.delivered_date_key          AS dw_delivered_key,
       o.delivered_customer_ts::DATE AS staging_delivered
FROM dw.fact_order_items f
JOIN staging.orders o USING (order_id)
WHERE f.order_id = 'test_late_1';


-- =====================================================================
-- PITFALL 3 — > vs >=
-- =====================================================================

-- Step 7a. Order A arrives at exactly 12:00:00 (watermark day + 2)
INSERT INTO staging.orders (order_id, customer_id, order_status,
                            purchase_ts, delivered_customer_ts, estimated_delivery_ts)
SELECT 'test_tie_A',
       (SELECT customer_id FROM staging.customers ORDER BY customer_id LIMIT 1),
       'delivered',
       DATE_TRUNC('day', c.last_loaded_ts) + INTERVAL '2 days 12 hours',
       DATE_TRUNC('day', c.last_loaded_ts) + INTERVAL '6 days',
       DATE_TRUNC('day', c.last_loaded_ts) + INTERVAL '10 days'
FROM staging.etl_control c
WHERE c.table_name = 'fact_order_items';

INSERT INTO staging.order_items (order_id, order_item_id, product_id, seller_id, price, freight_value)
VALUES ('test_tie_A', 1,
        (SELECT product_id FROM staging.products ORDER BY product_id LIMIT 1),
        (SELECT seller_id  FROM staging.sellers  ORDER BY seller_id  LIMIT 1),
        50.00, 5.00);

-- Step 7b. TERMINAL: run the Python script week9_day2.py 
--          expected: watermark = A's purchase time (… 12:00:00)


-- Step 7c. Order B arrives late in staging, with the SAME purchase_ts as A
INSERT INTO staging.orders (order_id, customer_id, order_status,
                            purchase_ts, delivered_customer_ts, estimated_delivery_ts)
SELECT 'test_tie_B', customer_id, order_status,
       purchase_ts, delivered_customer_ts, estimated_delivery_ts
FROM staging.orders
WHERE order_id = 'test_tie_A';

INSERT INTO staging.order_items (order_id, order_item_id, product_id, seller_id, price, freight_value)
VALUES ('test_tie_B', 1,
        (SELECT product_id FROM staging.products ORDER BY product_id LIMIT 1),
        (SELECT seller_id  FROM staging.sellers  ORDER BY seller_id  LIMIT 1),
        70.00, 7.00);

-- Step 7d. TERMINAL: run the Python script
--   week9_day2.py     → read=0 loaded=0  (purchase_ts > watermark is FALSE for B)
--   week9_day2_v2.py  → B is loaded; A is re-read but not duplicated


-- Step 8. Check: both A and B should be in the fact, once each
--   week9_day2.py     → only test_tie_A        BUG: B is missed forever
--   week9_day2_v2.py  → test_tie_A and test_tie_B, rows = 1 each   FIXED
SELECT o.order_id,
       o.purchase_ts,
       COUNT(f.order_id) AS rows_in_dw
FROM staging.orders o
LEFT JOIN dw.fact_order_items f USING (order_id)
WHERE o.order_id IN ('test_tie_A', 'test_tie_B')
GROUP BY o.order_id, o.purchase_ts
ORDER BY o.order_id;

-- What each run did
SELECT status, rows_read, rows_loaded, rows_rejected, watermark_from, watermark_to
FROM staging.etl_log
WHERE step_name = 'load_fact_order_items'
ORDER BY log_id DESC
LIMIT 6;


-- =====================================================================
-- Step 9. CLEANUP — remove the test orders and put the watermark back
--         Change the timestamp to the value you wrote down in Step 0.
-- =====================================================================
BEGIN;

DELETE FROM dw.fact_order_items
WHERE order_id IN ('test_late_1', 'test_tie_A', 'test_tie_B');

DELETE FROM staging.order_items
WHERE order_id IN ('test_late_1', 'test_tie_A', 'test_tie_B');

DELETE FROM staging.orders
WHERE order_id IN ('test_late_1', 'test_tie_A', 'test_tie_B');

UPDATE staging.etl_control
SET last_loaded_ts = '2018-09-03 09:06:57'        -- ← your value from Step 0
WHERE table_name = 'fact_order_items';

COMMIT;
