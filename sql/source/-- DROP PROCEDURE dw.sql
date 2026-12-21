-- DROP PROCEDURE dw.upsert_dims();

CREATE OR REPLACE PROCEDURE dw.upsert_dims()
 LANGUAGE plpgsql
AS $procedure$
BEGIN
    CALL dw.ensure_unknown_members();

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
           photos_qty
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
$procedure$
;
