/* =====================================================================
   Week 9 · Day 1 — IN CLASS: Break, then fix
   ---------------------------------------------------------------------
   Run one step at a time in DBeaver (select the block, Ctrl+Enter).

   Why a practice table?
     dw.fact_order_items has PRIMARY KEY (order_id, order_item_id), so a
     second plain INSERT fails with "duplicate key value violates unique
     constraint" instead of doubling. That is a re-run failure too.
     To SEE the doubling, we copy the table WITHOUT its primary key.
   ===================================================================== */

-- ---------------------------------------------------------------------
-- Step 0. Practice table: same columns, no primary key
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS dw.fact_order_items_practice;
CREATE TABLE dw.fact_order_items_practice (LIKE dw.fact_order_items);  -- copies columns only


-- ---------------------------------------------------------------------
-- Step 1. BREAK — the Week 8 load: a plain INSERT. Run this block TWICE.
-- ---------------------------------------------------------------------
INSERT INTO dw.fact_order_items_practice
       (order_id, order_item_id, customer_key, product_key, seller_key,
        purchase_date_key, delivered_date_key, estimated_date_key,
        order_status, price, freight_value)
SELECT i.order_id,
       i.order_item_id,
       COALESCE(dc.customer_key, -1),
       COALESCE(dp.product_key,  -1),
       COALESCE(ds.seller_key,   -1),
       COALESCE(d_pur.date_key,  -1),
       COALESCE(d_del.date_key,  -1),
       COALESCE(d_est.date_key,  -1),
       o.order_status,
       i.price,
       i.freight_value
FROM staging.order_items i
LEFT JOIN staging.orders   o     ON o.order_id      = i.order_id
LEFT JOIN dw.dim_customer  dc    ON dc.customer_id  = o.customer_id
LEFT JOIN dw.dim_product   dp    ON dp.product_id   = i.product_id
LEFT JOIN dw.dim_seller    ds    ON ds.seller_id    = i.seller_id
LEFT JOIN dw.dim_date      d_pur ON d_pur.full_date = o.purchase_ts::DATE
LEFT JOIN dw.dim_date      d_del ON d_del.full_date = o.delivered_customer_ts::DATE
LEFT JOIN dw.dim_date      d_est ON d_est.full_date = o.estimated_delivery_ts::DATE;


-- ---------------------------------------------------------------------
-- Step 2. Count rows — did they double?
--   total_rows = 2 x distinct_grain  → every row is in the table twice
-- ---------------------------------------------------------------------
SELECT (SELECT COUNT(*) FROM staging.order_items)                 AS staging_rows,
       COUNT(*)                                                    AS total_rows,
       COUNT(DISTINCT (order_id, order_item_id))                   AS distinct_grain,
       SUM(price)                                                  AS revenue
FROM dw.fact_order_items_practice;


-- ---------------------------------------------------------------------
-- Step 3. FIX — delete + insert inside BEGIN / COMMIT. Run this block TWICE.
--   The DELETE removes what this load is about to write (here: everything),
--   so each run replaces the rows instead of adding to them.
--   If the INSERT fails, ROLLBACK keeps the old rows — nothing is half-loaded.
-- ---------------------------------------------------------------------
BEGIN;

DELETE FROM dw.fact_order_items_practice;

INSERT INTO dw.fact_order_items_practice
       (order_id, order_item_id, customer_key, product_key, seller_key,
        purchase_date_key, delivered_date_key, estimated_date_key,
        order_status, price, freight_value)
SELECT i.order_id,
       i.order_item_id,
       COALESCE(dc.customer_key, -1),
       COALESCE(dp.product_key,  -1),
       COALESCE(ds.seller_key,   -1),
       COALESCE(d_pur.date_key,  -1),
       COALESCE(d_del.date_key,  -1),
       COALESCE(d_est.date_key,  -1),
       o.order_status,
       i.price,
       i.freight_value
FROM staging.order_items i
LEFT JOIN staging.orders   o     ON o.order_id      = i.order_id
LEFT JOIN dw.dim_customer  dc    ON dc.customer_id  = o.customer_id
LEFT JOIN dw.dim_product   dp    ON dp.product_id   = i.product_id
LEFT JOIN dw.dim_seller    ds    ON ds.seller_id    = i.seller_id
LEFT JOIN dw.dim_date      d_pur ON d_pur.full_date = o.purchase_ts::DATE
LEFT JOIN dw.dim_date      d_del ON d_del.full_date = o.delivered_customer_ts::DATE
LEFT JOIN dw.dim_date      d_est ON d_est.full_date = o.estimated_delivery_ts::DATE;

COMMIT;


-- ---------------------------------------------------------------------
-- Step 4. Prove it — run Step 3 again, then this. The numbers must not change.
--   total_rows = distinct_grain = staging_rows  → idempotent
-- ---------------------------------------------------------------------
SELECT (SELECT COUNT(*) FROM staging.order_items)                 AS staging_rows,
       COUNT(*)                                                    AS total_rows,
       COUNT(DISTINCT (order_id, order_item_id))                   AS distinct_grain,
       COUNT(*) = COUNT(DISTINCT (order_id, order_item_id))        AS is_idempotent
FROM dw.fact_order_items_practice;


-- ---------------------------------------------------------------------
-- Finished early? Grain check that STOPS the script if duplicates exist
-- ---------------------------------------------------------------------
DO $$
DECLARE v_dupes INT;
BEGIN
    SELECT COUNT(*) - COUNT(DISTINCT (order_id, order_item_id))
    INTO v_dupes
    FROM dw.fact_order_items_practice;

    IF v_dupes > 0 THEN
        RAISE EXCEPTION 'Grain check failed: % duplicate rows in fact_order_items_practice', v_dupes;
    END IF;
    RAISE NOTICE 'Grain check passed: no duplicates';
END $$;


-- Clean up when done
-- DROP TABLE dw.fact_order_items_practice;
