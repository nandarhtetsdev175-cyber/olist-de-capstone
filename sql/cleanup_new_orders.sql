-- ============================================================
-- cleanup_new_orders.sql — remove the seed rows from seed_new_orders.sql
--
-- SECTION A (raw)    : always needed — deletes the inserted source rows
-- SECTION B (dw)     : only needed if a DAG run ALREADY loaded them
--                      (the pipeline never deletes dw rows on its own)
--
-- Run:  psql -d olist_dw -f sql/cleanup_new_orders.sql
-- ============================================================

-- ---------- A) raw layer (children first, then parents) ----------
DELETE FROM raw.order_reviews  WHERE review_id LIKE 'new_review%';
DELETE FROM raw.order_payments WHERE order_id LIKE 'new_order%';
DELETE FROM raw.order_items    WHERE order_id LIKE 'new_order%';
DELETE FROM raw.orders         WHERE order_id LIKE 'new_order%';

-- ---------- B) dw layer — run ONLY if the test rows were already loaded ----------
-- check first:
--   SELECT count(*) FROM dw.fact_order_items WHERE order_id LIKE 'new_order%';
DELETE FROM dw.fact_reviews     WHERE review_id LIKE 'new_review%';
DELETE FROM dw.fact_payments    WHERE order_id LIKE 'new_order%';
DELETE FROM dw.fact_order_items WHERE order_id LIKE 'new_order%';

-- dim_date extension added by the Jan-2019 test dates
-- (check first: SELECT max(full_date) FROM dw.dim_date;  -- if a real run
--  produced dates beyond Jan-2019 this would remove them too)
DELETE FROM dw.dim_date WHERE date_key >= 20190101;

-- dim_customer / dim_product / dim_seller / dim_payment_type:
--   nothing to delete — the seed reused existing business keys,
--   so no new dim members were created.

-- ---------- verify ----------
SELECT 'raw_orders'       AS t, count(*) FROM raw.orders         WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'raw_items',        count(*) FROM raw.order_items    WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'raw_payments',     count(*) FROM raw.order_payments WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'raw_reviews',      count(*) FROM raw.order_reviews  WHERE review_id LIKE 'new_review%'
UNION ALL SELECT 'dw_items',         count(*) FROM dw.fact_order_items WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'dw_payments',      count(*) FROM dw.fact_payments    WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'dw_reviews',       count(*) FROM dw.fact_reviews     WHERE review_id LIKE 'new_review%';
-- expected: all 0
