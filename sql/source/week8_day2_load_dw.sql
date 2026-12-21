/* =====================================================================
   Week 8 · Day 2 — Load the Olist star schema: staging → dw
   ---------------------------------------------------------------------
   Matches the existing dw tables (column names, types, identity keys).

   What this file creates
     1. dw tables (CREATE TABLE IF NOT EXISTS — existing tables are kept)
     2. dw.ensure_unknown_members()  -- the -1 "UNKNOWN" row in every dim
     3. dw.load_dw()                 -- the full rebuild: dims, then facts
     4. dw.check_dw()                -- the four validation checks
     5. dw.run_dw_load()             -- wrapper: load + etl_control watermark + etl_log

   How to run (DBeaver: Execute SQL Script, Alt+X)
     CALL dw.run_dw_load(NULL);      -- returns 'success' or 'failed: <reason>'
     SELECT * FROM dw.check_dw();    -- passed = true on every row

   Load pattern (full rebuild, safe to re-run)
     1. TRUNCATE all facts            -- facts point at the dims, so they go first
     2. DELETE dims WHERE key <> -1   -- keep the unknown member
     3. INSERT dims from staging
     4. INSERT facts, looking up the new keys (missing key → -1)
     All in one transaction: if any step fails, the old dw stays.

   Source tables
     staging: customers, sellers, products, orders, order_items, reviews
     raw:     order_payments  (staging has no payments table yet — see 3.3)
   ===================================================================== */

CREATE SCHEMA IF NOT EXISTS dw;

-- ---------------------------------------------------------------------
-- 1. Tables (same structure as the existing dw)
-- ---------------------------------------------------------------------

-- grain: one row per customer_id (Olist issues a new customer_id per order)
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key        INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id         VARCHAR NOT NULL UNIQUE,
    customer_unique_id  VARCHAR,
    zip_code_prefix     VARCHAR,
    city                VARCHAR,
    state               CHAR(2)
);

-- grain: one row per seller
CREATE TABLE IF NOT EXISTS dw.dim_seller (
    seller_key          INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id           VARCHAR NOT NULL UNIQUE,
    zip_code_prefix     VARCHAR,
    city                VARCHAR,
    state               CHAR(2)
);

-- grain: one row per product
CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key         INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id          VARCHAR NOT NULL UNIQUE,
    category_pt         VARCHAR,
    category_en         VARCHAR,
    weight_g            INT,
    photos_qty          INT
);

-- grain: one row per payment type (key assigned by the load, not identity)
CREATE TABLE IF NOT EXISTS dw.dim_payment_type (
    payment_type_key    INT PRIMARY KEY,
    payment_type        VARCHAR NOT NULL UNIQUE
);

-- grain: one row per calendar day; date_key = YYYYMMDD (smart key)
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key        INT PRIMARY KEY,
    full_date       DATE NOT NULL UNIQUE,
    year            SMALLINT,
    quarter         SMALLINT,
    month           SMALLINT,
    month_name      VARCHAR,
    day_name        VARCHAR,
    is_weekend      BOOLEAN
);

-- grain: one row per order item (order_id + order_item_id)
CREATE TABLE IF NOT EXISTS dw.fact_order_items (
    order_id            VARCHAR  NOT NULL,     -- degenerate dimension
    order_item_id       SMALLINT NOT NULL,
    customer_key        INT NOT NULL REFERENCES dw.dim_customer (customer_key),
    product_key         INT NOT NULL REFERENCES dw.dim_product (product_key),
    seller_key          INT NOT NULL REFERENCES dw.dim_seller (seller_key),
    purchase_date_key   INT NOT NULL REFERENCES dw.dim_date (date_key),
    delivered_date_key  INT NOT NULL REFERENCES dw.dim_date (date_key),   -- -1 = not delivered yet
    estimated_date_key  INT NOT NULL REFERENCES dw.dim_date (date_key),
    order_status        VARCHAR,
    price               NUMERIC,
    freight_value       NUMERIC,
    PRIMARY KEY (order_id, order_item_id)
);

-- grain: one row per payment (order_id + payment_sequential)
CREATE TABLE IF NOT EXISTS dw.fact_payments (
    order_id              VARCHAR NOT NULL,
    payment_sequential    INT     NOT NULL,
    customer_key          INT NOT NULL REFERENCES dw.dim_customer (customer_key),
    payment_type_key      INT NOT NULL REFERENCES dw.dim_payment_type (payment_type_key),
    purchase_date_key     INT NOT NULL REFERENCES dw.dim_date (date_key),
    payment_installments  INT,
    payment_value         NUMERIC,
    PRIMARY KEY (order_id, payment_sequential)
);

-- grain: one row per review per order (review_id alone is NOT unique in Olist)
CREATE TABLE IF NOT EXISTS dw.fact_reviews (
    review_id           VARCHAR NOT NULL,
    order_id            VARCHAR NOT NULL,
    customer_key        INT NOT NULL REFERENCES dw.dim_customer (customer_key),
    review_date_key     INT NOT NULL REFERENCES dw.dim_date (date_key),
    review_score        SMALLINT,                -- non-additive: use AVG, never SUM
    has_comment         BOOLEAN,
    answer_hours        NUMERIC,
    PRIMARY KEY (review_id, order_id)
);


-- ---------------------------------------------------------------------
-- 2. Unknown members: one -1 row per dimension
--    ON CONFLICT DO NOTHING = does nothing if the -1 row already exists
--    OVERRIDING SYSTEM VALUE = allowed to write -1 into an IDENTITY key
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.ensure_unknown_members()
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO dw.dim_customer (customer_key, customer_id, customer_unique_id, city, state)
    OVERRIDING SYSTEM VALUE
    VALUES (-1, 'UNKNOWN', 'UNKNOWN', 'unknown', 'NA')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_seller (seller_key, seller_id, city, state)
    OVERRIDING SYSTEM VALUE
    VALUES (-1, 'UNKNOWN', 'unknown', 'NA')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_product (product_key, product_id, category_pt, category_en)
    OVERRIDING SYSTEM VALUE
    VALUES (-1, 'UNKNOWN', 'unknown', 'unknown')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_payment_type (payment_type_key, payment_type)
    VALUES (-1, 'unknown')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_date (date_key, full_date, day_name)
    VALUES (-1, DATE '1900-01-01', 'unknown')
    ON CONFLICT DO NOTHING;
END;
$$;


-- ---------------------------------------------------------------------
-- 3. The load: full rebuild of the star
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.load_dw()
LANGUAGE plpgsql
AS $$
BEGIN
    -- 3.1 Facts first: they reference the dims ---------------------------
    TRUNCATE dw.fact_order_items, dw.fact_payments, dw.fact_reviews;

    -- 3.2 Dims: delete everything except the unknown member -------------
    CALL dw.ensure_unknown_members();
    DELETE FROM dw.dim_customer     WHERE customer_key     <> -1;
    DELETE FROM dw.dim_seller       WHERE seller_key       <> -1;
    DELETE FROM dw.dim_product      WHERE product_key      <> -1;
    DELETE FROM dw.dim_payment_type WHERE payment_type_key <> -1;
    DELETE FROM dw.dim_date         WHERE date_key         <> -1;

    -- 3.3 Load dims --------------------------------------------------------
    INSERT INTO dw.dim_customer (customer_id, customer_unique_id, zip_code_prefix, city, state)
    SELECT customer_id,
           customer_unique_id,
           zip_code_prefix,
           city,
           state
    FROM staging.customers;

    INSERT INTO dw.dim_seller (seller_id, zip_code_prefix, city, state)
    SELECT seller_id,
           zip_code_prefix,
           city,
           state
    FROM staging.sellers;

    -- staging.products already carries the English category (category_en)
    INSERT INTO dw.dim_product (product_id, category_pt, category_en, weight_g, photos_qty)
    SELECT product_id,
           COALESCE(category_pt, 'unknown'),
           COALESCE(category_en, category_pt, 'unknown'),
           weight_g,
           photos_qty
    FROM staging.products;

    -- NOTE: staging has no payments table yet, so payments come from raw.
    -- When a staging.order_payments exists, change raw. to staging. here and in 3.4.
    INSERT INTO dw.dim_payment_type (payment_type_key, payment_type)
    SELECT ROW_NUMBER() OVER (ORDER BY payment_type), payment_type
    FROM (SELECT DISTINCT payment_type
          FROM raw.order_payments
          WHERE payment_type IS NOT NULL) t;

    -- dim_date: every day from the first order to the last delivery/estimate/review
    INSERT INTO dw.dim_date (date_key, full_date, year, quarter, month,
                             month_name, day_name, is_weekend)
    SELECT TO_CHAR(d, 'YYYYMMDD')::INT,
           d::DATE,
           EXTRACT(YEAR    FROM d)::SMALLINT,
           EXTRACT(QUARTER FROM d)::SMALLINT,
           EXTRACT(MONTH   FROM d)::SMALLINT,
           TRIM(TO_CHAR(d, 'Month')),
           TRIM(TO_CHAR(d, 'Day')),
           EXTRACT(ISODOW  FROM d) IN (6, 7)
    FROM generate_series(
            (SELECT MIN(purchase_ts)::DATE FROM staging.orders),
            (SELECT GREATEST(MAX(o.estimated_delivery_ts)::DATE,
                             MAX(o.delivered_customer_ts)::DATE,
                             (SELECT MAX(review_creation_ts)::DATE FROM staging.reviews))
             FROM staging.orders o),
            INTERVAL '1 day') AS d;

    -- 3.4 Load facts (LEFT JOIN + COALESCE: a missing dim row becomes -1) --
    INSERT INTO dw.fact_order_items (order_id, order_item_id, customer_key, product_key, seller_key,
                                     purchase_date_key, delivered_date_key, estimated_date_key,
                                     order_status, price, freight_value)
    SELECT i.order_id,
           i.order_item_id,
           COALESCE(dc.customer_key, -1),
           COALESCE(dp.product_key,  -1),
           COALESCE(ds.seller_key,   -1),
           COALESCE(d_pur.date_key,  -1),
           COALESCE(d_del.date_key,  -1),          -- -1 = not delivered yet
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

    INSERT INTO dw.fact_payments (order_id, payment_sequential, customer_key, payment_type_key,
                                  purchase_date_key, payment_installments, payment_value)
    SELECT p.order_id,
           p.payment_sequential,
           COALESCE(dc.customer_key,     -1),
           COALESCE(dt.payment_type_key, -1),
           COALESCE(dd.date_key,         -1),
           p.payment_installments,
           p.payment_value
    FROM raw.order_payments p                         -- see NOTE in 3.3
    LEFT JOIN staging.orders      o  ON o.order_id       = p.order_id
    LEFT JOIN dw.dim_customer     dc ON dc.customer_id   = o.customer_id
    LEFT JOIN dw.dim_payment_type dt ON dt.payment_type  = p.payment_type
    LEFT JOIN dw.dim_date         dd ON dd.full_date     = o.purchase_ts::DATE;

    -- staging.reviews has no comment text or answer time, so these stay NULL
    INSERT INTO dw.fact_reviews (review_id, order_id, customer_key, review_date_key,
                                 review_score, has_comment, answer_hours)
    SELECT r.review_id,
           r.order_id,
           COALESCE(dc.customer_key, -1),
           COALESCE(dd.date_key,     -1),
           r.review_score,
           NULL,
           NULL
    FROM staging.reviews r
    LEFT JOIN staging.orders   o  ON o.order_id      = r.order_id
    LEFT JOIN dw.dim_customer  dc ON dc.customer_id  = o.customer_id
    LEFT JOIN dw.dim_date      dd ON dd.full_date    = r.review_creation_ts::DATE;
END;
$$;


-- ---------------------------------------------------------------------
-- 4. The four validation checks
--    1) row count   2) grain   3) unknown keys   4) revenue reconciliation
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dw.check_dw()
RETURNS TABLE (check_name TEXT, expected NUMERIC, actual NUMERIC, passed BOOLEAN)
LANGUAGE sql
AS $$
    -- 1. Row count: the fact has exactly one row per staging order item
    SELECT '1. fact_order_items row count = staging.order_items',
           (SELECT COUNT(*) FROM staging.order_items)::NUMERIC,
           (SELECT COUNT(*) FROM dw.fact_order_items)::NUMERIC,
           (SELECT COUNT(*) FROM staging.order_items) = (SELECT COUNT(*) FROM dw.fact_order_items)
    UNION ALL
    -- 2. Grain: one dim_customer row per customer_id (plus the -1 row)
    SELECT '2. dim_customer grain (one row per customer_id)',
           (SELECT COUNT(DISTINCT customer_id) FROM dw.dim_customer)::NUMERIC,
           (SELECT COUNT(*) FROM dw.dim_customer)::NUMERIC,
           (SELECT COUNT(DISTINCT customer_id) FROM dw.dim_customer) = (SELECT COUNT(*) FROM dw.dim_customer)
    UNION ALL
    -- 3. Unknown keys: fact rows whose customer, product, seller or purchase date was not found
    --    (delivered_date_key = -1 is expected for orders not delivered yet, so it is not counted)
    SELECT '3. fact_order_items rows pointing at -1 (should be 0)',
           0::NUMERIC,
           (SELECT COUNT(*) FROM dw.fact_order_items
            WHERE -1 IN (customer_key, product_key, seller_key, purchase_date_key))::NUMERIC,
           NOT EXISTS (SELECT 1 FROM dw.fact_order_items
                       WHERE -1 IN (customer_key, product_key, seller_key, purchase_date_key))
    UNION ALL
    -- 4. Reconciliation: total revenue in dw = total in staging
    SELECT '4. SUM(price) dw = staging',
           (SELECT COALESCE(SUM(price), 0) FROM staging.order_items)::NUMERIC,
           (SELECT COALESCE(SUM(price), 0) FROM dw.fact_order_items)::NUMERIC,
           (SELECT COALESCE(SUM(price), 0) FROM staging.order_items)
             = (SELECT COALESCE(SUM(price), 0) FROM dw.fact_order_items);
$$;


-- ---------------------------------------------------------------------
-- 5. Wrapper: run the load, record the watermark, log the run
--    staging.etl_control row 'dw' = latest order date the dw was built from.
--    Full rebuild still reads ALL rows; the watermark records how far the dw
--    reaches (Week 9 Day 2 uses it to load only new rows).
--    On failure, everything inside the BEGIN ... EXCEPTION block is rolled
--    back (old dw and old watermark stay) and a 'failed' row is logged.
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.run_dw_load(INOUT p_status TEXT DEFAULT NULL)
LANGUAGE plpgsql
AS $$
DECLARE
    v_run_id   UUID      := gen_random_uuid();
    v_started  TIMESTAMP := clock_timestamp();
    v_wm_from  TIMESTAMP;
    v_wm_to    TIMESTAMP;
    v_read     INT;
    v_loaded   INT;
    v_error    TEXT;
BEGIN
    -- watermark: last order date the dw was built from (NULL on the first run)
    SELECT last_loaded_ts INTO v_wm_from
    FROM staging.etl_control
    WHERE table_name = 'dw';

    SELECT COUNT(*), MAX(o.purchase_ts)
    INTO v_read, v_wm_to
    FROM staging.order_items i
    LEFT JOIN staging.orders o USING (order_id);

    BEGIN
        CALL dw.load_dw();
        SELECT COUNT(*) INTO v_loaded FROM dw.fact_order_items;

        -- move the watermark only after a successful load (same transaction)
        UPDATE staging.etl_control
        SET last_loaded_ts = v_wm_to
        WHERE table_name = 'dw';
        IF NOT FOUND THEN
            INSERT INTO staging.etl_control (table_name, last_loaded_ts)
            VALUES ('dw', v_wm_to);
        END IF;
    EXCEPTION WHEN OTHERS THEN
        v_error := SQLERRM;
    END;

    INSERT INTO staging.etl_log
        (run_id, step_name, started_at, finished_at, status,
         rows_read, rows_loaded, rows_rejected,
         watermark_from, watermark_to, message)
    VALUES
        (v_run_id, 'load_dw', v_started, clock_timestamp(),
         CASE WHEN v_error IS NULL THEN 'success' ELSE 'failed' END,
         v_read, COALESCE(v_loaded, 0), v_read - COALESCE(v_loaded, 0),
         v_wm_from,
         CASE WHEN v_error IS NULL THEN v_wm_to ELSE v_wm_from END,
         v_error);

    p_status := CASE WHEN v_error IS NULL THEN 'success' ELSE 'failed: ' || v_error END;
END;
$$;


-- ---------------------------------------------------------------------
-- Run it
-- ---------------------------------------------------------------------
-- CALL dw.run_dw_load(NULL);
-- SELECT * FROM dw.check_dw();
-- SELECT * FROM staging.etl_log ORDER BY log_id DESC LIMIT 5;
