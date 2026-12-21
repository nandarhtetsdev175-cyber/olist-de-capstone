-- =====================================================================
-- Week 9 Day 2 - Homework 1: SCD Type 1 on dw.dim_seller
-- =====================================================================

-- ---------------------------------------------------------------------
-- STEP 1: UNIQUE constraint on dw.dim_seller(seller_id)
--   ON CONFLICT (seller_id) needs a unique key to conflict on.
-- ---------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'dim_seller_seller_id_uq'
    ) THEN
        ALTER TABLE dw.dim_seller
            ADD CONSTRAINT dim_seller_seller_id_uq UNIQUE (seller_id);
    END IF;
END $$;

-- ---------------------------------------------------------------------
-- STEP 2: the upsert from slide 20 (SCD Type 1)
-- ---------------------------------------------------------------------

SELECT COUNT(* ) FROM staging.sellers s  --3097
SELECT COUNT(* )  FROM dw.dim_seller ds ; --3098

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


-- ---------------------------------------------------------------------
-- STEP 3: change one seller's city in staging, then re-run the upsert
-- ---------------------------------------------------------------------
-- 3a. remember the row count + back up the seller's real city (restore later)
SELECT COUNT(*) AS sellers_before FROM dw.dim_seller;        --  3098
--back old city --
DROP TABLE IF EXISTS staging.hw1_backup;
CREATE TABLE staging.hw1_backup AS
SELECT seller_id, city FROM staging.sellers ORDER BY seller_id LIMIT 1;

SELECT * FROM staging.hw1_backup;                            -- the old city

-- 3b. change the city in staging
UPDATE staging.sellers s
SET city = 'Test City'
FROM staging.hw1_backup b
WHERE s.seller_id = b.seller_id;

SELECT * FROM  staging.sellers where city='Test City'

-- 3c. re-run the same upsert (STEP 2 statement again)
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

-- ---------------------------------------------------------------------
-- STEP 4: check - one row for that seller, new city, row count unchanged
-- ---------------------------------------------------------------------
SELECT d.seller_key, d.seller_id, d.city, d.state
FROM dw.dim_seller d
JOIN staging.hw1_backup b ON b.seller_id = d.seller_id;
-- expect: exactly ONE row, city = 'Test City', same seller_key as before

SELECT COUNT(*) AS sellers_after FROM dw.dim_seller; --3098
-- expect: same as sellers_before -> the update did NOT add a row

- ---------------------------------------------------------------------
-- CLEANUP: put the real city back (staging + dw)
-- ---------------------------------------------------------------------
UPDATE staging.sellers s
SET city = b.city
FROM staging.hw1_backup b
WHERE s.seller_id = b.seller_id;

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

SELECT d.seller_id, d.city FROM dw.dim_seller d
JOIN staging.hw1_backup b ON b.seller_id = d.seller_id;
-- expect: the original city is back

DROP TABLE staging.hw1_backup;