-- =====================================================================
-- RECREATE the whole dw schema (all tables were dropped)
-- Same structure as sql/source/02_load_dw.sql — used by BOTH pipelines:
--   olist_dw_etl (homework DAG) and olist_capstone_etl (capstone)
-- Safe to re-run: CREATE TABLE IF NOT EXISTS + ON CONFLICT DO NOTHING
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS dw;

-- ---------------------------------------------------------------------
-- 1. DIMENSIONS (created before facts — facts reference them)
-- ---------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key        INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id         VARCHAR NOT NULL UNIQUE,
    customer_unique_id  VARCHAR,
    zip_code_prefix     VARCHAR,
    city                VARCHAR,
    state               CHAR(2)
);

CREATE TABLE IF NOT EXISTS dw.dim_seller (
    seller_key          INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id           VARCHAR NOT NULL UNIQUE,
    zip_code_prefix     VARCHAR,
    city                VARCHAR,
    state               CHAR(2)
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key         INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id          VARCHAR NOT NULL UNIQUE,
    category_pt         VARCHAR,
    category_en         VARCHAR,
    weight_g            INT,
    photos_qty          INT
);

CREATE TABLE IF NOT EXISTS dw.dim_payment_type (
    payment_type_key    INT PRIMARY KEY,        -- pipeline assigns max+1
    payment_type        VARCHAR NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key        INT PRIMARY KEY,            -- YYYYMMDD smart key
    full_date       DATE NOT NULL UNIQUE,
    year            SMALLINT,
    quarter         SMALLINT,
    month           SMALLINT,
    month_name      VARCHAR,
    day_name        VARCHAR,
    is_weekend      BOOLEAN
);

-- ---------------------------------------------------------------------
-- 2. FACTS
-- ---------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dw.fact_order_items (
    order_id            VARCHAR  NOT NULL,      -- degenerate dimension
    order_item_id       SMALLINT NOT NULL,
    customer_key        INT NOT NULL REFERENCES dw.dim_customer (customer_key),
    product_key         INT NOT NULL REFERENCES dw.dim_product (product_key),
    seller_key          INT NOT NULL REFERENCES dw.dim_seller (seller_key),
    purchase_date_key   INT NOT NULL REFERENCES dw.dim_date (date_key),
    delivered_date_key  INT NOT NULL REFERENCES dw.dim_date (date_key),  -- -1 = not delivered
    estimated_date_key  INT NOT NULL REFERENCES dw.dim_date (date_key),
    order_status        VARCHAR,
    price               NUMERIC,
    freight_value       NUMERIC,
    PRIMARY KEY (order_id, order_item_id)
);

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

CREATE TABLE IF NOT EXISTS dw.fact_reviews (
    review_id           VARCHAR NOT NULL,
    order_id            VARCHAR NOT NULL,
    customer_key        INT NOT NULL REFERENCES dw.dim_customer (customer_key),
    review_date_key     INT NOT NULL REFERENCES dw.dim_date (date_key),
    review_score        SMALLINT,              -- non-additive: use AVG, never SUM
    has_comment         BOOLEAN,
    answer_hours        NUMERIC,
    PRIMARY KEY (review_id, order_id)
);

-- ---------------------------------------------------------------------
-- 3. Control + log for the old SQL-procedure pipeline (harmless if unused)
-- ---------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dw.etl_control (
    table_name     TEXT PRIMARY KEY,
    last_loaded_ts TIMESTAMP NOT NULL DEFAULT '1900-01-01'
);

CREATE TABLE IF NOT EXISTS dw.etl_log (
    log_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id        UUID,
    step_name     TEXT,
    started_at    TIMESTAMP,
    finished_at   TIMESTAMP,
    status        TEXT,
    rows_read     INT,
    rows_loaded   INT,
    message       TEXT
);

-- ---------------------------------------------------------------------
-- 4. Unknown members (-1) — facts reference these, so they must exist
--    OVERRIDING SYSTEM VALUE lets us write -1 into an IDENTITY key
-- ---------------------------------------------------------------------

INSERT INTO dw.dim_customer (customer_key, customer_id, customer_unique_id, city, state)
OVERRIDING SYSTEM VALUE
VALUES (-1, 'UNKNOWN', 'UNKNOWN', 'unknown', 'NA')
ON CONFLICT DO NOTHING;

INSERT INTO dw.dim_seller (seller_key, seller_id, city, state)
OVERRIDING SYSTEM VALUE
VALUES (-1, 'UNKNOWN', 'unknown', 'NA')
ON CONFLICT DO NOTHING;

INSERT INTO dw.dim_product (product_key, product_id, category_en)
OVERRIDING SYSTEM VALUE
VALUES (-1, 'UNKNOWN', 'Unknown')
ON CONFLICT DO NOTHING;

INSERT INTO dw.dim_payment_type (payment_type_key, payment_type)
VALUES (-1, 'UNKNOWN')
ON CONFLICT DO NOTHING;

INSERT INTO dw.dim_date (date_key, full_date, month_name, day_name)
VALUES (-1, '1900-01-01', 'Unknown', 'Unknown')
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------
-- 5. dim_date calendar (capstone also self-extends it, but start covered)
-- ---------------------------------------------------------------------

INSERT INTO dw.dim_date
SELECT TO_CHAR(d, 'YYYYMMDD')::INT, d,
       EXTRACT(YEAR FROM d), EXTRACT(QUARTER FROM d),
       EXTRACT(MONTH FROM d),
       TO_CHAR(d, 'FMMonth'), TO_CHAR(d, 'FMDay'),
       EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series('2016-01-01'::date, '2018-12-31'::date,
                     INTERVAL '1 day') AS d
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------
-- 6. VERIFY: expect 8 tables + 2 control, dim counts ready for loading
-- ---------------------------------------------------------------------

SELECT table_name FROM information_schema.tables
WHERE table_schema = 'dw' ORDER BY table_name;

SELECT 'dim_customer' t, count(*) FROM dw.dim_customer
UNION ALL SELECT 'dim_date',     count(*) FROM dw.dim_date;
