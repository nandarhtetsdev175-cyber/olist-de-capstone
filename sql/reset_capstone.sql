-- =====================================================================
-- RESET for a fresh capstone run (olist_capstone_etl)
-- Wipes the pipeline's staging.* working/evidence tables and all dw.*
-- fact/dim data, then re-seeds the -1 members + dim_date calendar.
-- Does NOT touch staging.airflow_* (those belong to the homework DAG).
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. STAGING — batch tables, quarantine, evidence, watermark
-- ---------------------------------------------------------------------

TRUNCATE staging.orders, staging.order_items,
         staging.order_payments, staging.order_reviews,
         staging.customers, staging.products, staging.sellers,
         staging.orders_quarantine, staging.order_items_quarantine,
         staging.order_payments_quarantine, staging.order_reviews_quarantine,
         staging.dq_results, staging.etl_log;

DELETE FROM staging.etl_control WHERE table_name = 'capstone_etl';   -- the watermark

-- ---------------------------------------------------------------------
-- 2. DW — facts and dims (one TRUNCATE handles the FK references)
-- ---------------------------------------------------------------------

TRUNCATE dw.fact_order_items, dw.fact_payments, dw.fact_reviews,
         dw.dim_customer, dw.dim_product, dw.dim_seller,
         dw.dim_payment_type, dw.dim_date;

-- ---------------------------------------------------------------------
-- 3. Re-seed the -1 unknown members (facts reference them via FK)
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

-- dim_date calendar (the pipeline also self-extends it per batch)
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
-- 4. VERIFY — expect all zeros (except dim_date calendar + -1 members)
-- ---------------------------------------------------------------------

SELECT 'staging.etl_control rows' t, count(*) FROM staging.etl_control
UNION ALL SELECT 'staging.etl_log',     count(*) FROM staging.etl_log
UNION ALL SELECT 'staging.orders',      count(*) FROM staging.orders
UNION ALL SELECT 'dw.fact_order_items', count(*) FROM dw.fact_order_items
UNION ALL SELECT 'dw.dim_customer',     count(*) FROM dw.dim_customer   -- 1 (-1 member)
UNION ALL SELECT 'dw.dim_date',         count(*) FROM dw.dim_date;      -- ~1097 + 1
