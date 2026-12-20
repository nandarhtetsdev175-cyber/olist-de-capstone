/* =====================================================================
   Week 9 · Day 1 — HOMEWORK: Idempotent dw load (answer key)
   ---------------------------------------------------------------------
   Replaces the Week 8 full rebuild (TRUNCATE + DELETE dims) with loads
   that are safe to run any number of times AND keep dim keys stable.

     Dims              → UPSERT on the natural key (the -1 row is never touched)
     fact_order_items  → DELETE + INSERT by purchase date
     fact_payments     → UPSERT on its grain (order_id, payment_sequential)
     fact_reviews      → UPSERT on its grain (review_id, order_id)   -- bonus

   Needs the Week 8 script first (dw tables + dw.ensure_unknown_members).

   How to run (DBeaver: Execute SQL Script, Alt+X — then run the checks)
     CALL dw.run_idempotent_load();                            -- all dates
     CALL dw.run_idempotent_load('2018-08-01', '2018-08-01');  -- one day
     SELECT * FROM dw.row_counts();                            -- screenshot this
   ===================================================================== */


-- ---------------------------------------------------------------------
-- 1. Dimensions: UPSERT on the natural key
--    New natural key  → INSERT (gets a new surrogate key)
--    Existing key     → UPDATE the attributes, the surrogate key stays the same
--    WHERE ... IS DISTINCT FROM → skip rows that did not change (no useless updates)
--    'UNKNOWN' is never in staging, so the -1 row is never touched.
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.upsert_dims()
LANGUAGE plpgsql
AS $$
BEGIN
    DELETE FROM dw.dim_customer     WHERE customer_key     <> -1;
    DELETE FROM dw.dim_seller       WHERE seller_key       <> -1;
    DELETE FROM dw.dim_product      WHERE product_key      <> -1;
    DELETE FROM dw.dim_payment_type WHERE payment_type_key <> -1;
    DELETE FROM dw.dim_date         WHERE date_key         <> -1;

    -- dim_customer (natural key: customer_id)
    INSERT INTO dw.dim_customer (customer_id, customer_unique_id, zip_code_prefix, city, state)
    SELECT customer_id, customer_unique_id, zip_code_prefix, city, state
    FROM staging.customers
    ON CONFLICT (customer_id) DO UPDATE
    SET customer_unique_id = EXCLUDED.customer_unique_id,
        zip_code_prefix    = EXCLUDED.zip_code_prefix,
        city               = EXCLUDED.city,
        state              = EXCLUDED.state
    WHERE (dw.dim_customer.customer_unique_id, dw.dim_customer.zip_code_prefix,
           dw.dim_customer.city, dw.dim_customer.state)
          IS DISTINCT FROM
          (EXCLUDED.customer_unique_id, EXCLUDED.zip_code_prefix,
           EXCLUDED.city, EXCLUDED.state);

    -- dim_seller (natural key: seller_id)
    INSERT INTO dw.dim_seller (seller_id, zip_code_prefix, city, state)
    SELECT seller_id, zip_code_prefix, city, state
    FROM staging.sellers
    ON CONFLICT (seller_id) DO UPDATE
    SET zip_code_prefix = EXCLUDED.zip_code_prefix,
        city            = EXCLUDED.city,
        state           = EXCLUDED.state
    WHERE (dw.dim_seller.zip_code_prefix, dw.dim_seller.city, dw.dim_seller.state)
          IS DISTINCT FROM
          (EXCLUDED.zip_code_prefix, EXCLUDED.city, EXCLUDED.state);

    -- dim_product (natural key: product_id)
    INSERT INTO dw.dim_product (product_id, category_pt, category_en, weight_g, photos_qty)
    SELECT product_id,
           COALESCE(category_pt, 'unknown'),
           COALESCE(category_en, category_pt, 'unknown'),
           weight_g,
           product_photos_qty
    FROM staging.products
    ON CONFLICT (product_id) DO UPDATE
    SET category_pt = EXCLUDED.category_pt,
        category_en = EXCLUDED.category_en,
        weight_g    = EXCLUDED.weight_g,
        photos_qty  = EXCLUDED.photos_qty
    WHERE (dw.dim_product.category_pt, dw.dim_product.category_en,
           dw.dim_product.weight_g, dw.dim_product.photos_qty)
          IS DISTINCT FROM
          (EXCLUDED.category_pt, EXCLUDED.category_en,
           EXCLUDED.weight_g, EXCLUDED.photos_qty);

    -- dim_payment_type: the key is not IDENTITY, so a NEW type gets MAX(key) + 1, + 2 ...
    -- Existing types keep their key. Only payment_type exists, so nothing to update.
    INSERT INTO dw.dim_payment_type (payment_type_key, payment_type)
    SELECT (SELECT COALESCE(MAX(payment_type_key), 0) FROM dw.dim_payment_type)
             + ROW_NUMBER() OVER (ORDER BY t.payment_type),
           t.payment_type
    FROM (SELECT DISTINCT payment_type
          FROM raw.order_payments                   -- staging has no payments table yet
          WHERE payment_type IS NOT NULL) t
    WHERE NOT EXISTS (SELECT 1 FROM dw.dim_payment_type d
                      WHERE d.payment_type = t.payment_type);

    -- dim_date: a date never changes, so add missing days only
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
            INTERVAL '1 day') AS d
    ON CONFLICT (date_key) DO NOTHING;
END;
$$;


-- ---------------------------------------------------------------------
-- 2. fact_order_items: DELETE + INSERT by purchase date
--    Both statements use the SAME date range → a re-run replaces those days only.
--    Days outside the range are not touched.
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.load_fact_order_items(p_from DATE, p_to DATE)
LANGUAGE plpgsql
AS $$
BEGIN
    -- 2.1 delete the slice we are about to load
    DELETE FROM dw.fact_order_items
    WHERE purchase_date_key BETWEEN TO_CHAR(p_from, 'YYYYMMDD')::INT
                                AND TO_CHAR(p_to,   'YYYYMMDD')::INT;

    -- 2.2 insert the same slice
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
    JOIN      staging.orders   o     ON o.order_id      = i.order_id
    LEFT JOIN dw.dim_customer  dc    ON dc.customer_id  = o.customer_id
    LEFT JOIN dw.dim_product   dp    ON dp.product_id   = i.product_id
    LEFT JOIN dw.dim_seller    ds    ON ds.seller_id    = i.seller_id
    LEFT JOIN dw.dim_date      d_pur ON d_pur.full_date = o.purchase_ts::DATE
    LEFT JOIN dw.dim_date      d_del ON d_del.full_date = o.delivered_customer_ts::DATE
    LEFT JOIN dw.dim_date      d_est ON d_est.full_date = o.estimated_delivery_ts::DATE
    WHERE o.purchase_ts >= p_from                    -- same range as the DELETE
      AND o.purchase_ts <  p_to + 1;                 -- < next day: includes all of p_to
END;
$$;


-- ---------------------------------------------------------------------
-- 3. fact_payments: UPSERT on the grain (order_id, payment_sequential)
--    Works because the table has PRIMARY KEY (order_id, payment_sequential).
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.upsert_fact_payments()
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO dw.fact_payments (order_id, payment_sequential, customer_key, payment_type_key,
                                  purchase_date_key, payment_installments, payment_value)
    SELECT p.order_id,
           p.payment_sequential,
           COALESCE(dc.customer_key,     -1),
           COALESCE(dt.payment_type_key, -1),
           COALESCE(dd.date_key,         -1),
           p.payment_installments,
           p.payment_value
    FROM raw.order_payments p
    LEFT JOIN staging.orders      o  ON o.order_id      = p.order_id
    LEFT JOIN dw.dim_customer     dc ON dc.customer_id  = o.customer_id
    LEFT JOIN dw.dim_payment_type dt ON dt.payment_type = p.payment_type
    LEFT JOIN dw.dim_date         dd ON dd.full_date    = o.purchase_ts::DATE
    ON CONFLICT (order_id, payment_sequential) DO UPDATE
    SET customer_key         = EXCLUDED.customer_key,      -- EXCLUDED = the row we tried to insert
        payment_type_key     = EXCLUDED.payment_type_key,
        purchase_date_key    = EXCLUDED.purchase_date_key,
        payment_installments = EXCLUDED.payment_installments,
        payment_value        = EXCLUDED.payment_value
    WHERE (dw.fact_payments.customer_key, dw.fact_payments.payment_type_key,
           dw.fact_payments.purchase_date_key, dw.fact_payments.payment_installments,
           dw.fact_payments.payment_value)
          IS DISTINCT FROM
          (EXCLUDED.customer_key, EXCLUDED.payment_type_key, EXCLUDED.purchase_date_key,
           EXCLUDED.payment_installments, EXCLUDED.payment_value);
END;
$$;


-- ---------------------------------------------------------------------
-- 4. fact_reviews (bonus): UPSERT on the grain (review_id, order_id)
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.upsert_fact_reviews()
LANGUAGE plpgsql
AS $$
BEGIN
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
    LEFT JOIN staging.orders  o  ON o.order_id     = r.order_id
    LEFT JOIN dw.dim_customer dc ON dc.customer_id = o.customer_id
    LEFT JOIN dw.dim_date     dd ON dd.full_date   = r.review_creation_ts::DATE
    ON CONFLICT (review_id, order_id) DO UPDATE
    SET customer_key    = EXCLUDED.customer_key,
        review_date_key = EXCLUDED.review_date_key,
        review_score    = EXCLUDED.review_score
    WHERE (dw.fact_reviews.customer_key, dw.fact_reviews.review_date_key,
           dw.fact_reviews.review_score)
          IS DISTINCT FROM
          (EXCLUDED.customer_key, EXCLUDED.review_date_key, EXCLUDED.review_score);
END;
$$;


-- ---------------------------------------------------------------------
-- 5. The whole load: dims first, then facts — one CALL = one transaction
--    No dates given → every purchase date in staging.orders.
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.run_idempotent_load(p_from DATE DEFAULT NULL,
                                                   p_to   DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
BEGIN
    IF p_from IS NULL THEN
        SELECT MIN(purchase_ts)::DATE INTO p_from FROM staging.orders;
    END IF;
    IF p_to IS NULL THEN
        SELECT MAX(purchase_ts)::DATE INTO p_to FROM staging.orders;
    END IF;

    CALL dw.upsert_dims();                         -- 1. dims (keys stay stable)
    CALL dw.load_fact_order_items(p_from, p_to);   -- 2. delete + insert by date
    CALL dw.upsert_fact_payments();                -- 3. upsert
    CALL dw.upsert_fact_reviews();                 -- 4. upsert (bonus)

    RAISE NOTICE 'Loaded % to %', p_from, p_to;
END;
$$;


-- ---------------------------------------------------------------------
-- 6. Row counts for the screenshot: run after run 1 and after run 2
--    is_idempotent = true on every row → no duplicates on the grain
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dw.row_counts()
RETURNS TABLE (table_name TEXT, total_rows BIGINT, distinct_grain BIGINT, is_idempotent BOOLEAN)
LANGUAGE sql
AS $$
    SELECT 'dim_customer',     COUNT(*), COUNT(DISTINCT customer_id),   COUNT(*) = COUNT(DISTINCT customer_id)   FROM dw.dim_customer
    UNION ALL
    SELECT 'dim_seller',       COUNT(*), COUNT(DISTINCT seller_id),     COUNT(*) = COUNT(DISTINCT seller_id)     FROM dw.dim_seller
    UNION ALL
    SELECT 'dim_product',      COUNT(*), COUNT(DISTINCT product_id),    COUNT(*) = COUNT(DISTINCT product_id)    FROM dw.dim_product
    UNION ALL
    SELECT 'dim_payment_type', COUNT(*), COUNT(DISTINCT payment_type),  COUNT(*) = COUNT(DISTINCT payment_type)  FROM dw.dim_payment_type
    UNION ALL
    SELECT 'dim_date',         COUNT(*), COUNT(DISTINCT full_date),     COUNT(*) = COUNT(DISTINCT full_date)     FROM dw.dim_date
    UNION ALL
    SELECT 'fact_order_items', COUNT(*), COUNT(DISTINCT (order_id, order_item_id)),
           COUNT(*) = COUNT(DISTINCT (order_id, order_item_id))     FROM dw.fact_order_items
    UNION ALL
    SELECT 'fact_payments',    COUNT(*), COUNT(DISTINCT (order_id, payment_sequential)),
           COUNT(*) = COUNT(DISTINCT (order_id, payment_sequential)) FROM dw.fact_payments
    UNION ALL
    SELECT 'fact_reviews',     COUNT(*), COUNT(DISTINCT (review_id, order_id)),
           COUNT(*) = COUNT(DISTINCT (review_id, order_id))         FROM dw.fact_reviews;
$$;


-- ---------------------------------------------------------------------
-- 7. Run it twice and compare
-- ---------------------------------------------------------------------
-- CALL dw.run_idempotent_load();          -- run 1
-- SELECT * FROM dw.row_counts();          -- screenshot 1
-- CALL dw.run_idempotent_load();          -- run 2
-- SELECT * FROM dw.row_counts();          -- screenshot 2: same numbers
-- SELECT * FROM dw.check_dw();            -- Week 8 checks still pass
--
-- Extra proof that dim keys do not change between runs:
-- SELECT seller_id, seller_key FROM dw.dim_seller ORDER BY seller_id LIMIT 5;   -- before and after
