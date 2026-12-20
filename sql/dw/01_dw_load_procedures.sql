-- =====================================================================
-- OLIST DW LOAD: staging -> dw (star schema)
-- Prerequisite : staging tables loaded  (CALL staging.run_etl();)
-- Order        : dimensions first (customer, seller, product, date),
--                then facts (fact_order_items, fact_reviews)
-- Dimensions   : UPSERT (SCD Type 1). Cannot TRUNCATE - facts reference them.
-- Facts        : TRUNCATE + full reload (re-runnable).
-- Logging      : dw.etl_log (one row per step per run),
--                dw.etl_control (last successful load per table)
-- Validation   : section 5 queries -> the four checks
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS dw;

-- ---------------------------------------------------------------------
-- 1. TABLES (safe to re-run)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_customer (
  customer_key        INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  customer_id         VARCHAR(32) NOT NULL UNIQUE,
  customer_unique_id  VARCHAR(32),
  zip_code_prefix     VARCHAR(5),
  city                VARCHAR(100),
  state               CHAR(2)
);

CREATE TABLE IF NOT EXISTS dw.dim_seller (
  seller_key       INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  seller_id        VARCHAR(32) NOT NULL UNIQUE,
  zip_code_prefix  VARCHAR(5),
  city             VARCHAR(100),
  state            CHAR(2)
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
  product_key  INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  product_id   VARCHAR(32) NOT NULL UNIQUE,
  category_pt  VARCHAR(100),
  category_en  VARCHAR(100),
  weight_g     INT,
  photos_qty   INT                     -- not available in staging -> NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
  date_key    INT PRIMARY KEY,         -- e.g. 20180315
  full_date   DATE NOT NULL UNIQUE,
  year        SMALLINT,
  quarter     SMALLINT,
  month       SMALLINT,
  month_name  VARCHAR(10),
  day_name    VARCHAR(10),
  is_weekend  BOOLEAN
);

CREATE TABLE IF NOT EXISTS dw.fact_order_items (
  order_id            VARCHAR(32) NOT NULL,                  -- degenerate
  order_item_id       SMALLINT    NOT NULL,
  customer_key        INT NOT NULL REFERENCES dw.dim_customer,
  product_key         INT NOT NULL REFERENCES dw.dim_product,
  seller_key          INT NOT NULL REFERENCES dw.dim_seller,
  purchase_date_key   INT NOT NULL REFERENCES dw.dim_date,
  delivered_date_key  INT NOT NULL REFERENCES dw.dim_date,
  estimated_date_key  INT NOT NULL REFERENCES dw.dim_date,
  order_status        VARCHAR(20),
  price               NUMERIC(10,2),                         -- additive
  freight_value       NUMERIC(10,2),                         -- additive
  PRIMARY KEY (order_id, order_item_id)                      -- = the grain
);

CREATE TABLE IF NOT EXISTS dw.fact_reviews (
  order_id          VARCHAR(32) PRIMARY KEY,                 -- degenerate, = the grain
  review_id         VARCHAR(32),                             -- degenerate (not unique)
  customer_key      INT NOT NULL REFERENCES dw.dim_customer,
  review_date_key   INT NOT NULL REFERENCES dw.dim_date,
  review_score      SMALLINT CHECK (review_score BETWEEN 1 AND 5)  -- non-additive: AVG
);

-- control + log tables for the DW load (same idea as staging.etl_control / etl_log)
CREATE TABLE IF NOT EXISTS dw.etl_control (
    table_name     TEXT PRIMARY KEY,
    last_loaded_ts TIMESTAMP NOT NULL DEFAULT '1900-01-01'   -- last successful load
);

CREATE TABLE IF NOT EXISTS dw.etl_log (
    log_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id        UUID,
    step_name     TEXT,
    started_at    TIMESTAMP,
    finished_at   TIMESTAMP,
    status        TEXT,            -- RUNNING / SUCCESS / FAILED
    rows_read     INT,
    rows_loaded   INT,             -- total rows in the table after the step
    message       TEXT
);

-- ---------------------------------------------------------------------
-- 2. DIMENSIONS (each one: Unknown member -1, then UPSERT from staging)
-- ---------------------------------------------------------------------

-- ---- dim_customer ---------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.load_dim_customer()
LANGUAGE plpgsql AS $$
DECLARE v_rows INT;
BEGIN
    INSERT INTO dw.dim_customer (customer_key, customer_id, city, state)
    OVERRIDING SYSTEM VALUE
    VALUES (-1, 'UNKNOWN', 'Unknown', '??')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_customer AS d
           (customer_id, customer_unique_id, zip_code_prefix, city, state)
    SELECT customer_id, customer_unique_id, zip_code_prefix, city, state
    FROM staging.customers
    ON CONFLICT (customer_id) DO UPDATE
    SET customer_unique_id = EXCLUDED.customer_unique_id,
        zip_code_prefix    = EXCLUDED.zip_code_prefix,
        city               = EXCLUDED.city,
        state              = EXCLUDED.state
    WHERE (d.customer_unique_id, d.zip_code_prefix, d.city, d.state)
          IS DISTINCT FROM
          (EXCLUDED.customer_unique_id, EXCLUDED.zip_code_prefix, EXCLUDED.city, EXCLUDED.state);

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'dw.dim_customer: % rows inserted/updated', v_rows;
END $$;

-- ---- dim_seller -----------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.load_dim_seller()
LANGUAGE plpgsql AS $$
DECLARE v_rows INT;
BEGIN
    INSERT INTO dw.dim_seller (seller_key, seller_id, city, state)
    OVERRIDING SYSTEM VALUE
    VALUES (-1, 'UNKNOWN', 'Unknown', '??')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_seller AS d
           (seller_id, zip_code_prefix, city, state)
    SELECT seller_id, zip_code_prefix, city, state
    FROM staging.sellers
    ON CONFLICT (seller_id) DO UPDATE
    SET zip_code_prefix = EXCLUDED.zip_code_prefix,
        city            = EXCLUDED.city,
        state           = EXCLUDED.state
    WHERE (d.zip_code_prefix, d.city, d.state)
          IS DISTINCT FROM
          (EXCLUDED.zip_code_prefix, EXCLUDED.city, EXCLUDED.state);

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'dw.dim_seller: % rows inserted/updated', v_rows;
END $$;

-- ---- dim_product ----------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.load_dim_product()
LANGUAGE plpgsql AS $$
DECLARE v_rows INT;
BEGIN
    INSERT INTO dw.dim_product (product_key, product_id, category_en)
    OVERRIDING SYSTEM VALUE
    VALUES (-1, 'UNKNOWN', 'Unknown')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_product AS d
           (product_id, category_pt, category_en, weight_g)
    SELECT product_id, category_pt, category_en, weight_g   -- translated in staging
    FROM staging.products
    ON CONFLICT (product_id) DO UPDATE
    SET category_pt = EXCLUDED.category_pt,
        category_en = EXCLUDED.category_en,
        weight_g    = EXCLUDED.weight_g
    WHERE (d.category_pt, d.category_en, d.weight_g)
          IS DISTINCT FROM
          (EXCLUDED.category_pt, EXCLUDED.category_en, EXCLUDED.weight_g);

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'dw.dim_product: % rows inserted/updated', v_rows;
END $$;

-- ---- dim_date (generated calendar, not from staging) ----------------
CREATE OR REPLACE PROCEDURE dw.load_dim_date()
LANGUAGE plpgsql AS $$
DECLARE v_rows INT;
BEGIN
    INSERT INTO dw.dim_date (date_key, full_date, month_name, day_name)
    VALUES (-1, '1900-01-01', 'Unknown', 'Unknown')
    ON CONFLICT DO NOTHING;

    INSERT INTO dw.dim_date
    SELECT TO_CHAR(d, 'YYYYMMDD')::INT, d,
           EXTRACT(YEAR FROM d), EXTRACT(QUARTER FROM d), EXTRACT(MONTH FROM d),
           TO_CHAR(d, 'FMMonth'), TO_CHAR(d, 'FMDay'),
           EXTRACT(ISODOW FROM d) IN (6, 7)
    FROM (SELECT generate_series('2016-01-01'::date, '2018-12-31'::date,
                                 INTERVAL '1 day')::date AS d) g
    ON CONFLICT (date_key) DO NOTHING;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'dw.dim_date: % rows inserted', v_rows;
END $$;

-- ---------------------------------------------------------------------
-- 3. FACTS (numbers from staging, keys from dims, -1 when not found)
-- ---------------------------------------------------------------------

-- ---- fact_order_items  (grain: one row per order item) --------------
CREATE OR REPLACE PROCEDURE dw.load_fact_order_items()
LANGUAGE plpgsql AS $$
DECLARE v_rows INT;
BEGIN
    TRUNCATE dw.fact_order_items;

    INSERT INTO dw.fact_order_items
           (order_id, order_item_id, customer_key, product_key, seller_key,
            purchase_date_key, delivered_date_key, estimated_date_key,
            order_status, price, freight_value)
    SELECT oi.order_id,
           oi.order_item_id,
           COALESCE(dc.customer_key, -1),
           COALESCE(dp.product_key,  -1),
           COALESCE(ds.seller_key,   -1),
           COALESCE(d_pur.date_key,  -1),
           COALESCE(d_del.date_key,  -1),
           COALESCE(d_est.date_key,  -1),
           o.order_status,
           oi.price,
           oi.freight_value
    FROM staging.order_items oi
    LEFT JOIN staging.orders   o     ON o.order_id      = oi.order_id
    LEFT JOIN dw.dim_customer  dc    ON dc.customer_id  = o.customer_id
    LEFT JOIN dw.dim_product   dp    ON dp.product_id   = oi.product_id
    LEFT JOIN dw.dim_seller    ds    ON ds.seller_id    = oi.seller_id
    LEFT JOIN dw.dim_date      d_pur ON d_pur.full_date = o.purchase_ts::DATE
    LEFT JOIN dw.dim_date      d_del ON d_del.full_date = o.delivered_customer_ts::DATE
    LEFT JOIN dw.dim_date      d_est ON d_est.full_date = o.estimated_delivery_ts::DATE;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'dw.fact_order_items: % rows loaded', v_rows;
END $$;

-- ---- fact_reviews  (grain: one row per review = per order) ----------
CREATE OR REPLACE PROCEDURE dw.load_fact_reviews()
LANGUAGE plpgsql AS $$
DECLARE v_rows INT;
BEGIN
    TRUNCATE dw.fact_reviews;

    INSERT INTO dw.fact_reviews
           (order_id, review_id, customer_key, review_date_key, review_score)
    SELECT r.order_id,
           r.review_id,
           COALESCE(dc.customer_key, -1),
           COALESCE(dd.date_key,     -1),
           r.review_score
    FROM staging.reviews r
    LEFT JOIN staging.orders  o  ON o.order_id     = r.order_id
    LEFT JOIN dw.dim_customer dc ON dc.customer_id = o.customer_id
    LEFT JOIN dw.dim_date     dd ON dd.full_date   = r.review_creation_ts::DATE;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'dw.fact_reviews: % rows loaded', v_rows;
END $$;

-- ---------------------------------------------------------------------
-- 4. MASTER PROCEDURE: dimensions BEFORE facts, one transaction
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.run_etl()
LANGUAGE plpgsql AS $$
DECLARE
    v_run_id UUID := gen_random_uuid();
    v_log_id BIGINT;
    v_step   RECORD;
    v_read   INT;
    v_count  INT;
BEGIN
    RAISE NOTICE '--- DW load started at % ---', clock_timestamp();

    -- (procedure, dw table, row count of the source it reads)
    FOR v_step IN
        SELECT * FROM (VALUES
            ('load_dim_customer',     'dim_customer',     'SELECT COUNT(*) FROM staging.customers'),
            ('load_dim_seller',       'dim_seller',       'SELECT COUNT(*) FROM staging.sellers'),
            ('load_dim_product',      'dim_product',      'SELECT COUNT(*) FROM staging.products'),
            ('load_dim_date',         'dim_date',         'SELECT COUNT(*) FROM generate_series(''2016-01-01''::date, ''2018-12-31''::date, INTERVAL ''1 day'')'),
            ('load_fact_order_items', 'fact_order_items', 'SELECT COUNT(*) FROM staging.order_items'),
            ('load_fact_reviews',     'fact_reviews',     'SELECT COUNT(*) FROM staging.reviews')
        ) s(proc_name, table_name, source_count_sql)
    LOOP
        -- make sure a control row exists for this table
        INSERT INTO dw.etl_control (table_name) VALUES (v_step.table_name)
        ON CONFLICT (table_name) DO NOTHING;

        -- log the step as RUNNING (outside BEGIN, so it survives a failure)
        INSERT INTO dw.etl_log (run_id, step_name, started_at, status)
        VALUES (v_run_id, v_step.proc_name, clock_timestamp(), 'RUNNING')
        RETURNING log_id INTO v_log_id;

        BEGIN
            EXECUTE format('CALL dw.%I()', v_step.proc_name);

            EXECUTE v_step.source_count_sql INTO v_read;
            EXECUTE format('SELECT COUNT(*) FROM dw.%I', v_step.table_name) INTO v_count;

            UPDATE dw.etl_log
            SET status = 'SUCCESS', finished_at = clock_timestamp(),
                rows_read = v_read, rows_loaded = v_count
            WHERE log_id = v_log_id;

            UPDATE dw.etl_control
            SET last_loaded_ts = clock_timestamp()
            WHERE table_name = v_step.table_name;

        EXCEPTION WHEN OTHERS THEN
            -- mark the step FAILED, keep the row counts from before the error,
            -- then stop: later steps (e.g. facts) must not run on bad dims
            UPDATE dw.etl_log
            SET status = 'FAILED', finished_at = clock_timestamp(), message = SQLERRM
            WHERE log_id = v_log_id;
            RAISE WARNING 'dw.% FAILED: %', v_step.proc_name, SQLERRM;
            RETURN;
        END;
    END LOOP;

    RAISE NOTICE '--- DW load finished at % ---', clock_timestamp();
END $$;

-- ---------------------------------------------------------------------
-- 5. VALIDATION: four checks before you trust it
--    Run AFTER CALL dw.run_etl();
--    Either SELECT * FROM dw.validate_dw(); (PASS/FAIL report)
--    or run the plain queries below and compare the numbers.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dw.validate_dw()
RETURNS TABLE (check_name TEXT, expected NUMERIC, actual NUMERIC, status TEXT)
LANGUAGE sql AS $$
WITH checks AS (
    -- 1. row counts: staging rows = dw rows
    SELECT '1_row_count fact_order_items' AS c,
           (SELECT COUNT(*) FROM staging.order_items)::NUMERIC AS e,
           (SELECT COUNT(*) FROM dw.fact_order_items)::NUMERIC AS a
    UNION ALL SELECT '1_row_count fact_reviews',
           (SELECT COUNT(*) FROM staging.reviews),
           (SELECT COUNT(*) FROM dw.fact_reviews)

    -- 2. totals reconcile: SUM for additive price, AVG for score
    UNION ALL SELECT '2_total SUM(price)',
           (SELECT SUM(price) FROM staging.order_items),
           (SELECT SUM(price) FROM dw.fact_order_items)
    UNION ALL SELECT '2_total AVG(review_score)',
           (SELECT ROUND(AVG(review_score), 4) FROM staging.reviews),
           (SELECT ROUND(AVG(review_score), 4) FROM dw.fact_reviews)

    -- 3. unknown keys: expected = staging rows whose lookup finds nothing
    UNION ALL SELECT '3_unknown customer_key',
           (SELECT COUNT(*) FROM staging.order_items oi
            LEFT JOIN staging.orders    o ON o.order_id    = oi.order_id
            LEFT JOIN staging.customers c ON c.customer_id = o.customer_id
            WHERE c.customer_id IS NULL),
           (SELECT COUNT(*) FROM dw.fact_order_items WHERE customer_key = -1)
    UNION ALL SELECT '3_unknown product_key',
           (SELECT COUNT(*) FROM staging.order_items oi
            LEFT JOIN staging.products p ON p.product_id = oi.product_id
            WHERE p.product_id IS NULL),
           (SELECT COUNT(*) FROM dw.fact_order_items WHERE product_key = -1)
    UNION ALL SELECT '3_unknown seller_key',
           (SELECT COUNT(*) FROM staging.order_items oi
            LEFT JOIN staging.sellers s ON s.seller_id = oi.seller_id
            WHERE s.seller_id IS NULL),
           (SELECT COUNT(*) FROM dw.fact_order_items WHERE seller_key = -1)
    UNION ALL SELECT '3_unknown delivered_date_key',
           (SELECT COUNT(*) FROM staging.order_items oi
            JOIN staging.orders o ON o.order_id = oi.order_id
            WHERE o.delivered_customer_ts IS NULL
               OR o.delivered_customer_ts::DATE NOT BETWEEN '2016-01-01' AND '2018-12-31'),
           (SELECT COUNT(*) FROM dw.fact_order_items WHERE delivered_date_key = -1)
    UNION ALL SELECT '3_unknown review_date_key',
           (SELECT COUNT(*) FROM staging.reviews
            WHERE review_creation_ts IS NULL
               OR review_creation_ts::DATE NOT BETWEEN '2016-01-01' AND '2018-12-31'),
           (SELECT COUNT(*) FROM dw.fact_reviews WHERE review_date_key = -1)

    -- 4. grain: no duplicates (expect 0)
    UNION ALL SELECT '4_grain fact_order_items', 0,
           (SELECT COUNT(*) FROM (SELECT 1 FROM dw.fact_order_items
                                  GROUP BY order_id, order_item_id HAVING COUNT(*) > 1) x)
    UNION ALL SELECT '4_grain fact_reviews', 0,
           (SELECT COUNT(*) FROM (SELECT 1 FROM dw.fact_reviews
                                  GROUP BY order_id HAVING COUNT(*) > 1) x)
)
SELECT c, e, a, CASE WHEN e = a THEN 'PASS' ELSE 'FAIL' END
FROM checks;
$$;

-- the same checks as plain queries (no function needed)

-- 1. Row counts match  (staging_rows = dw_rows)
SELECT (SELECT COUNT(*) FROM staging.order_items) AS staging_rows,
       (SELECT COUNT(*) FROM dw.fact_order_items) AS dw_rows;

SELECT (SELECT COUNT(*) FROM staging.reviews) AS staging_rows,
       (SELECT COUNT(*) FROM dw.fact_reviews) AS dw_rows;

-- 2. Totals reconcile  (price is additive -> SUM, score is not -> AVG)
SELECT (SELECT SUM(price) FROM staging.order_items) AS staging_price,
       (SELECT SUM(price) FROM dw.fact_order_items) AS dw_price;

SELECT (SELECT AVG(review_score) FROM staging.reviews) AS staging_avg,
       (SELECT AVG(review_score) FROM dw.fact_reviews) AS dw_avg;

-- 3. How many Unknown keys?  (undelivered orders -> delivered_date_key = -1 is expected)
SELECT COUNT(*) FILTER (WHERE customer_key = -1)       AS unknown_customer,
       COUNT(*) FILTER (WHERE product_key = -1)        AS unknown_product,
       COUNT(*) FILTER (WHERE seller_key = -1)         AS unknown_seller,
       COUNT(*) FILTER (WHERE delivered_date_key = -1) AS unknown_delivered
FROM dw.fact_order_items;

-- 4. Grain is unique  (expect 0 rows)
SELECT order_id, order_item_id, COUNT(*)
FROM dw.fact_order_items
GROUP BY 1, 2 HAVING COUNT(*) > 1;

SELECT order_id, COUNT(*)
FROM dw.fact_reviews
GROUP BY 1 HAVING COUNT(*) > 1;

-- ---------------------------------------------------------------------
-- 6. RUN IT
-- ---------------------------------------------------------------------
-- CALL staging.run_etl();            -- 1st: raw -> staging
-- CALL dw.run_etl();                 -- 2nd: staging -> dw (logs to dw.etl_log)
-- then run the section 5 queries     -- 3rd: compare the numbers
-- or: SELECT * FROM dw.validate_dw();           -- same checks, PASS/FAIL report
-- SELECT * FROM dw.etl_log ORDER BY log_id DESC;   -- what happened per step
-- SELECT * FROM dw.etl_control;                  -- last successful load per table
