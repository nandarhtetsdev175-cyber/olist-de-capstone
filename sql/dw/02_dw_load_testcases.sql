-- =====================================================================
-- TEST SCRIPT for the DW load (sql/dw/01_dw_load_procedures.sql)
-- Run top to bottom, one section at a time, and read the PASS/FAIL
-- output or NOTICE after each step.
-- Every test row uses an id starting with 'TEST_' and is removed in
-- the CLEANUP step at the end.
--
--   T1  full load            -> row counts and totals match staging
--   T2  re-run (idempotent)  -> same counts, same surrogate keys
--   T3  SCD Type 1 update    -> attribute overwritten, key unchanged
--   T4  new dimension member -> new seller gets a new key
--   T5  orphans -> -1        -> missing customer/product/seller/date map to -1
--   T6  grain + score rules  -> duplicate PK rejected, score 6 rejected
--   T7  FK protection        -> TRUNCATE on a referenced dimension fails
-- =====================================================================

-- ---------------------------------------------------------------------
-- STEP 0: prerequisites - every staging table must have rows
-- ---------------------------------------------------------------------
SELECT t, n, CASE WHEN n > 0 THEN 'OK' ELSE 'EMPTY -> run CALL staging.run_etl();' END AS status
FROM (
    SELECT 'customers' AS t, COUNT(*) AS n FROM staging.customers
    UNION ALL SELECT 'sellers',     COUNT(*) FROM staging.sellers
    UNION ALL SELECT 'products',    COUNT(*) FROM staging.products
    UNION ALL SELECT 'orders',      COUNT(*) FROM staging.orders
    UNION ALL SELECT 'order_items', COUNT(*) FROM staging.order_items
    UNION ALL SELECT 'reviews',     COUNT(*) FROM staging.reviews
) s;


-- ---------------------------------------------------------------------
-- T1: full load, then row counts and totals must match staging
-- ---------------------------------------------------------------------
CALL dw.run_etl();

SELECT 'T1 full load' AS test,
       CASE WHEN (SELECT COUNT(*)   FROM staging.order_items) = (SELECT COUNT(*)   FROM dw.fact_order_items)
             AND (SELECT COUNT(*)   FROM staging.reviews)     = (SELECT COUNT(*)   FROM dw.fact_reviews)
             AND (SELECT SUM(price) FROM staging.order_items) = (SELECT SUM(price) FROM dw.fact_order_items)
            THEN 'PASS' ELSE 'FAIL' END AS result;


-- ---------------------------------------------------------------------
-- T2: re-run must give the same result (idempotent)
--     Snapshot row counts + seller keys, run again, compare.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.dw_test_counts, staging.dw_test_seller_keys;

CREATE TABLE staging.dw_test_counts AS
SELECT 'dim_customer' AS tbl, COUNT(*) AS n FROM dw.dim_customer
UNION ALL SELECT 'dim_seller',       COUNT(*) FROM dw.dim_seller
UNION ALL SELECT 'dim_product',      COUNT(*) FROM dw.dim_product
UNION ALL SELECT 'dim_date',         COUNT(*) FROM dw.dim_date
UNION ALL SELECT 'fact_order_items', COUNT(*) FROM dw.fact_order_items
UNION ALL SELECT 'fact_reviews',     COUNT(*) FROM dw.fact_reviews;

CREATE TABLE staging.dw_test_seller_keys AS
SELECT seller_id, seller_key, city FROM dw.dim_seller;

CALL dw.run_etl();                                     -- second run

SELECT 'T2a re-run: same row counts' AS test,
       CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS result
FROM staging.dw_test_counts b
JOIN (
    SELECT 'dim_customer' AS tbl, COUNT(*) AS n FROM dw.dim_customer
    UNION ALL SELECT 'dim_seller',       COUNT(*) FROM dw.dim_seller
    UNION ALL SELECT 'dim_product',      COUNT(*) FROM dw.dim_product
    UNION ALL SELECT 'dim_date',         COUNT(*) FROM dw.dim_date
    UNION ALL SELECT 'fact_order_items', COUNT(*) FROM dw.fact_order_items
    UNION ALL SELECT 'fact_reviews',     COUNT(*) FROM dw.fact_reviews
) a ON a.tbl = b.tbl
WHERE a.n <> b.n;

SELECT 'T2b re-run: surrogate keys unchanged' AS test,
       CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS result
FROM staging.dw_test_seller_keys b
JOIN dw.dim_seller d ON d.seller_id = b.seller_id
WHERE d.seller_key <> b.seller_key;


-- ---------------------------------------------------------------------
-- T3: SCD Type 1 - change a seller's city in staging, reload the dim
--     Expect: dim city = 'Test City', seller_key unchanged
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.dw_test_seller_backup;
CREATE TABLE staging.dw_test_seller_backup AS          -- original row, restored at cleanup
SELECT * FROM staging.sellers ORDER BY seller_id LIMIT 1;

UPDATE staging.sellers s
SET city = 'Test City'
FROM staging.dw_test_seller_backup b
WHERE s.seller_id = b.seller_id;

CALL dw.load_dim_seller();

SELECT 'T3 SCD1 update' AS test,
       d.seller_id, k.seller_key AS key_before, d.seller_key AS key_after,
       k.city AS city_before, d.city AS city_after,
       CASE WHEN d.city = 'Test City' AND d.seller_key = k.seller_key
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM staging.dw_test_seller_backup b
JOIN dw.dim_seller d             ON d.seller_id = b.seller_id
JOIN staging.dw_test_seller_keys k ON k.seller_id = b.seller_id;


-- ---------------------------------------------------------------------
-- T4: new seller in staging -> new row in dim_seller with a new key
-- ---------------------------------------------------------------------
INSERT INTO staging.sellers (seller_id, zip_code_prefix, city, state)
VALUES ('TEST_SELLER_NEW', '01001', 'Test City', 'SP');

CALL dw.load_dim_seller();

SELECT 'T4 new dimension member' AS test,
       seller_key, seller_id, city, state,
       CASE WHEN seller_key > 0 THEN 'PASS' ELSE 'FAIL' END AS result
FROM dw.dim_seller
WHERE seller_id = 'TEST_SELLER_NEW';


-- ---------------------------------------------------------------------
-- T5: orphan rows must map to the Unknown member (-1), never be dropped
--   TEST_ORDER_ORPHAN    : order, product, seller not found -> all keys -1
--   TEST_ORDER_NEWSELLER : real product + TEST_SELLER_NEW   -> real keys
--   review on TEST_ORDER_ORPHAN dated 2030 (outside dim_date) -> customer -1, date -1
-- ---------------------------------------------------------------------
INSERT INTO staging.order_items
       (order_id, order_item_id, product_id, seller_id,
        shipping_limit_ts, price, freight_value, total_amount)
VALUES ('TEST_ORDER_ORPHAN', 1, 'TEST_PRODUCT_MISSING', 'TEST_SELLER_MISSING',
        '2030-01-10', 10.00, 1.00, 11.00),
       ('TEST_ORDER_NEWSELLER', 1, (SELECT product_id FROM staging.products ORDER BY product_id LIMIT 1),
        'TEST_SELLER_NEW', '2030-01-10', 20.00, 2.00, 22.00);

INSERT INTO staging.reviews (order_id, review_id, review_score, review_creation_ts)
VALUES ('TEST_ORDER_ORPHAN', 'TEST_REVIEW', 5, '2030-01-01');

CALL dw.load_fact_order_items();
CALL dw.load_fact_reviews();

SELECT 'T5a orphan item -> all keys -1' AS test,
       customer_key, product_key, seller_key,
       purchase_date_key, delivered_date_key, estimated_date_key,
       CASE WHEN customer_key = -1 AND product_key = -1 AND seller_key = -1
             AND purchase_date_key = -1 AND delivered_date_key = -1 AND estimated_date_key = -1
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM dw.fact_order_items
WHERE order_id = 'TEST_ORDER_ORPHAN';

SELECT 'T5b new seller is looked up (not -1)' AS test,
       f.seller_key, f.product_key,
       CASE WHEN f.seller_key = d.seller_key AND f.product_key > 0
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM dw.fact_order_items f
JOIN dw.dim_seller d ON d.seller_id = 'TEST_SELLER_NEW'
WHERE f.order_id = 'TEST_ORDER_NEWSELLER';

SELECT 'T5c orphan review -> customer -1, date -1' AS test,
       customer_key, review_date_key, review_score,
       CASE WHEN customer_key = -1 AND review_date_key = -1
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM dw.fact_reviews
WHERE order_id = 'TEST_ORDER_ORPHAN';

-- Orphans are kept, not dropped: counts and totals still match staging
SELECT 'T5d counts + totals with orphans' AS test,
       CASE WHEN (SELECT COUNT(*)   FROM staging.order_items) = (SELECT COUNT(*)   FROM dw.fact_order_items)
             AND (SELECT COUNT(*)   FROM staging.reviews)     = (SELECT COUNT(*)   FROM dw.fact_reviews)
             AND (SELECT SUM(price) FROM staging.order_items) = (SELECT SUM(price) FROM dw.fact_order_items)
            THEN 'PASS' ELSE 'FAIL' END AS result;


-- ---------------------------------------------------------------------
-- T6: grain and measure rules are enforced by constraints
--     Read the NOTICE output. A FAIL raises an error and rolls back.
-- ---------------------------------------------------------------------
DO $$
BEGIN
    INSERT INTO dw.fact_reviews (order_id, review_id, customer_key, review_date_key, review_score)
    SELECT order_id, review_id, customer_key, review_date_key, review_score
    FROM dw.fact_reviews LIMIT 1;                              -- same order_id again
    RAISE EXCEPTION 'T6a FAIL: duplicate review accepted - grain is broken';
EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'T6a PASS: duplicate order_id rejected (%)', SQLERRM;
END $$;

DO $$
BEGIN
    INSERT INTO dw.fact_order_items
    SELECT * FROM dw.fact_order_items LIMIT 1;                 -- same (order_id, order_item_id)
    RAISE EXCEPTION 'T6b FAIL: duplicate order item accepted - grain is broken';
EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'T6b PASS: duplicate (order_id, order_item_id) rejected (%)', SQLERRM;
END $$;

DO $$
BEGIN
    INSERT INTO dw.fact_reviews (order_id, review_id, customer_key, review_date_key, review_score)
    VALUES ('TEST_ORDER_BADSCORE', 'TEST_REVIEW', -1, -1, 6);
    RAISE EXCEPTION 'T6c FAIL: review_score 6 accepted';
EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'T6c PASS: review_score outside 1-5 rejected (%)', SQLERRM;
END $$;


-- ---------------------------------------------------------------------
-- T7: dimensions cannot be truncated while facts reference them
--     (this is why dims are UPSERTed and loaded before facts)
-- ---------------------------------------------------------------------
DO $$
BEGIN
    TRUNCATE dw.dim_seller;
    RAISE EXCEPTION 'T7 FAIL: dim_seller was truncated - FK missing';
EXCEPTION WHEN feature_not_supported THEN
    RAISE NOTICE 'T7 PASS: TRUNCATE blocked by FK (%)', SQLERRM;
END $$;


-- ---------------------------------------------------------------------
-- CLEANUP: remove test rows, restore the changed seller, reload, re-check
-- ---------------------------------------------------------------------
DELETE FROM staging.order_items WHERE order_id LIKE 'TEST_%';
DELETE FROM staging.reviews     WHERE order_id LIKE 'TEST_%';
DELETE FROM staging.sellers     WHERE seller_id LIKE 'TEST_%';

UPDATE staging.sellers s
SET city = b.city
FROM staging.dw_test_seller_backup b
WHERE s.seller_id = b.seller_id;

CALL dw.run_etl();                                     -- facts reloaded without test rows

DELETE FROM dw.dim_seller WHERE seller_id LIKE 'TEST_%';  -- no fact references it now

SELECT 'CLEANUP no test rows left' AS test,
       CASE WHEN (SELECT COUNT(*) FROM dw.dim_seller       WHERE seller_id LIKE 'TEST_%')
               + (SELECT COUNT(*) FROM dw.fact_order_items WHERE order_id  LIKE 'TEST_%')
               + (SELECT COUNT(*) FROM dw.fact_reviews     WHERE order_id  LIKE 'TEST_%') = 0
            THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'CLEANUP counts + totals back to normal' AS test,
       CASE WHEN (SELECT COUNT(*)   FROM staging.order_items) = (SELECT COUNT(*)   FROM dw.fact_order_items)
             AND (SELECT COUNT(*)   FROM staging.reviews)     = (SELECT COUNT(*)   FROM dw.fact_reviews)
             AND (SELECT SUM(price) FROM staging.order_items) = (SELECT SUM(price) FROM dw.fact_order_items)
            THEN 'PASS' ELSE 'FAIL' END AS result;

DROP TABLE IF EXISTS staging.dw_test_counts,
                     staging.dw_test_seller_keys,
                     staging.dw_test_seller_backup;
