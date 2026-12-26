-- =====================================================================
-- clean_all.sql — wipe raw + staging + dw so the pipeline can be rebuilt
--                 from scratch.
--
-- Run with:  psql -d olist_capstone -f sql/clean_all.sql
-- Or in DBeaver: Execute Script (Alt+X)
--
-- How it works:
--   * TRUNCATE (not DELETE) -> fast, and RESTART IDENTITY resets the
--     dw surrogate keys (customer_key, product_key, seller_key) back to 1.
--   * CASCADE -> also truncates anything that references these tables.
--   * Tables that don't exist are skipped, so it is safe on any
--     state of the database.
--   * The DAG-owned staging.airflow_* tables are DROPPED entirely —
--     the Airflow DAG recreates them on its next run.
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. dw: facts first (they hold the FKs into the dims), then dims + logs
-- ---------------------------------------------------------------------
DO $$
DECLARE t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'dw.fact_order_items', 'dw.fact_payments', 'dw.fact_reviews',
        'dw.dim_customer', 'dw.dim_seller', 'dw.dim_product',
        'dw.dim_payment_type', 'dw.dim_date',
        'dw.etl_log', 'dw.etl_control'
    ] LOOP
        IF to_regclass(t) IS NOT NULL THEN
            EXECUTE format('TRUNCATE %s RESTART IDENTITY CASCADE', t);
            RAISE NOTICE 'truncated %', t;
        END IF;
    END LOOP;
END $$;

-- ---------------------------------------------------------------------
-- 2. staging: ETL tables + control/log/dq tables (skipped if missing)
-- ---------------------------------------------------------------------
DO $$
DECLARE t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'staging.customers', 'staging.sellers', 'staging.products',
        'staging.orders', 'staging.order_items', 'staging.reviews',
        'staging.sellers_scd2',
        'staging.etl_log', 'staging.etl_control',
        'staging.dq_results', 'staging.dq_check_result', 'staging.rejected_rows'
    ] LOOP
        IF to_regclass(t) IS NOT NULL THEN
            EXECUTE format('TRUNCATE %s RESTART IDENTITY CASCADE', t);
            RAISE NOTICE 'truncated %', t;
        END IF;
    END LOOP;
END $$;

-- staging.airflow_* belong to the Airflow DAG — drop them completely
DO $$
DECLARE r RECORD;
BEGIN
    FOR r IN
        SELECT tablename FROM pg_tables
        WHERE schemaname = 'staging' AND tablename LIKE 'airflow\_%'
    LOOP
        EXECUTE format('DROP TABLE staging.%I CASCADE', r.tablename);
        RAISE NOTICE 'dropped staging.%', r.tablename;
    END LOOP;
END $$;

-- ---------------------------------------------------------------------
-- 3. raw: the source layer — wipe it too
--    (reload needs the CSV files, see note at the bottom)
-- ---------------------------------------------------------------------
DO $$
DECLARE t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'raw.order_reviews', 'raw.order_payments', 'raw.order_items',
        'raw.orders', 'raw.products', 'raw.category_translation',
        'raw.sellers', 'raw.geolocation', 'raw.customers'
    ] LOOP
        IF to_regclass(t) IS NOT NULL THEN
            EXECUTE format('TRUNCATE %s CASCADE', t);
            RAISE NOTICE 'truncated %', t;
        END IF;
    END LOOP;
END $$;

-- ---------------------------------------------------------------------
-- Sanity check: every table should now be empty (all counts = 0)
-- ---------------------------------------------------------------------
SELECT schemaname, tablename,
       (xpath('/row/cnt/text()',
              query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I',
                                  schemaname, tablename), false, true, '')))[1]::text::int AS rows
FROM pg_tables
WHERE (schemaname = 'raw')
   OR (schemaname = 'staging')
   OR (schemaname = 'dw')
ORDER BY schemaname, tablename;


-- =====================================================================
-- RELOAD (run after this script)
-- ---------------------------------------------------------------------
-- Raw has no reload procedure — it comes from the CSVs.
-- If you truncated raw above, reload it FIRST (needs data/raw/*.csv):
--
--   PGOPTIONS="-c search_path=raw" psql -U postgres -d olist_dw -f sql/source/00_create_and_load_source_tables.sql
--
-- Then rebuild staging and dw with the existing procedures:
--
--   CALL staging.run_etl();          -- raw -> staging (truncates + reloads)
--   CALL dw.run_dw_load(NULL);       -- staging -> dw (facts + dims rebuild)
--   SELECT * FROM dw.check_dw();     -- all 4 checks should pass
--
-- Or via Airflow: trigger the olist_dw_etl DAG — it reads raw directly
-- and rebuilds its own staging.airflow_* tables itself.
-- =====================================================================
