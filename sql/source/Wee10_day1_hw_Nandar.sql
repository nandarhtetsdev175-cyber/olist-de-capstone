-- =====================================================================
-- Week 10 Day 1 · HOMEWORK — Date checks on order_items
-- ---------------------------------------------------------------------
--   Check A (range): shipping_limit_ts is not NULL and falls between
--                    2016 and 2020
--   Check B (logic): shipping_limit_ts is not before the order's
--                    purchase_ts (join staging.orders)

-- =====================================================================
CREATE OR REPLACE VIEW staging.dq_checks AS
WITH checks AS (

  -- ===== run BEFORE the dw load =====

  SELECT 'staging'                    AS stage,
         '1 row count: raw = staging' AS check_name,
         'staging.order_items'        AS table_name,
         'error'                      AS severity,
         ABS((SELECT COUNT(*) FROM raw.order_items)
           - (SELECT COUNT(*) FROM staging.order_items)) AS bad_rows

  UNION ALL
  SELECT 'staging', '2 unique grain', 'staging.order_items', 'error',
         (SELECT COUNT(*) - COUNT(DISTINCT (order_id, order_item_id))
          FROM staging.order_items)

  UNION ALL
  SELECT 'staging', '3 items without an order', 'staging.order_items', 'error',
         (SELECT COUNT(*)
          FROM staging.order_items i
          LEFT JOIN staging.orders o ON o.order_id = i.order_id
          WHERE o.order_id IS NULL)

  UNION ALL
  SELECT 'staging', '5 price between 0.01 and 10000', 'staging.order_items', 'warn',
         (SELECT COUNT(*) FROM staging.order_items
          WHERE price IS NULL OR price <= 0 OR price > 10000)

  UNION ALL
  SELECT 'staging', '5 order_status in allowed list', 'staging.orders', 'warn',
         (SELECT COUNT(*) FROM staging.orders
          WHERE order_status NOT IN ('created', 'approved', 'invoiced',
                'processing', 'shipped', 'delivered', 'canceled', 'unavailable'))

  -- ===== HOMEWORK: the two new staging checks =====

  -- Check A, range: shipping_limit_ts not NULL and within 2016-2020
  UNION ALL
  SELECT 'staging', 'A shipping_limit_ts in 2016-2020', 'staging.order_items', 'error',
         (SELECT COUNT(*) FROM staging.order_items
          WHERE shipping_limit_ts IS NULL
             OR EXTRACT(YEAR FROM shipping_limit_ts) NOT BETWEEN 2016 AND 2020)

  -- Check B, logic: shipping limit not before the order's purchase_ts
  UNION ALL
  SELECT 'staging', 'B shipping_limit_ts not before purchase_ts',
         'staging.order_items', 'error',
         (SELECT COUNT(*)
          FROM staging.order_items i
          JOIN staging.orders o ON o.order_id = i.order_id
          WHERE i.shipping_limit_ts < o.purchase_ts)



  UNION ALL
  SELECT 'dw', '1 row count: staging = dw', 'dw.fact_order_items', 'error',
         ABS((SELECT COUNT(*) FROM staging.order_items)
           - (SELECT COUNT(*) FROM dw.fact_order_items))

  UNION ALL
  SELECT 'dw', '3 unknown product or seller', 'dw.fact_order_items', 'error',
         (SELECT COUNT(*) FROM dw.fact_order_items
          WHERE product_key = -1 OR seller_key = -1)
)
SELECT stage, check_name, table_name, severity, bad_rows,
       bad_rows = 0 AS passed
FROM checks;

-- =====================================================================
-- STEP 1 · Run on clean data: PASS, or explain the real rows that fail

-- =====================================================================
SELECT stage, check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result
FROM staging.dq_checks
ORDER BY stage, check_name;

CALL staging.run_dq_checks('staging');
-- =====================================================================
-- STEP 2 · Break 3 known rows (-5 years), show FAIL
-- ---------------------------------------------------------------------
-- -5 years moves every item of these 3 orders to ~2011-2013:
--   before 2016 (fails Check A) AND before its purchase (fails Check B)
-- =====================================================================
UPDATE staging.order_items
SET shipping_limit_ts = shipping_limit_ts - INTERVAL '5 years'
WHERE order_id IN ('00010242fe8c5a6d1ba2dd792cb16214',
                   '00018f77f2f0320c557190d7a144bdd3',
                   '000229ec398224ef6ca0657da4fc703e');

CALL staging.run_dq_checks('staging');

SELECT check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result, checked_at
FROM staging.dq_results
ORDER BY dq_id DESC
LIMIT 7;
-- =====================================================================
-- STEP 3 · Reset: run_pipeline() reloads staging from raw -> both gates

-- =====================================================================
CALL public.run_pipeline();
SELECT run_id, check_name, severity, bad_rows,
       CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result, checked_at
FROM staging.dq_results
ORDER BY dq_id DESC
LIMIT 9;
