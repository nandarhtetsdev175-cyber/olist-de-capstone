/* =====================================================================
   Week 9 · Day 2 — Slide 15: Three ways to detect change  (row hash demo)
   ---------------------------------------------------------------------
   Olist has no updated_at column, so we detect seller changes with a
   ROW HASH: md5 of the columns, stored in the target, compared each run.

   Safe: works on a practice copy (dw.dim_seller_demo) and a backup of the
   rows it changes. Step 8 puts everything back.
   Run one step at a time in DBeaver (select the step, Alt+X).
   ===================================================================== */


-- =====================================================================
-- Step 1. What is a hash?
--   3 columns → one 32-character fingerprint
--   ROW(...)::text keeps the column positions and NULLs apart:
--   ('a', NULL) and (NULL, 'a') give different hashes
-- =====================================================================
SELECT seller_id, zip_code_prefix, city, state,
       ROW(zip_code_prefix, city, state)::text        AS row_text,
       md5(ROW(zip_code_prefix, city, state)::text)   AS row_hash
FROM staging.sellers
ORDER BY seller_id
LIMIT 5;

-- One letter changes → the whole hash changes
SELECT md5(ROW('13023', 'campinas', 'SP')::text) AS hash_1,
       md5(ROW('13023', 'Campinas', 'SP')::text) AS hash_2;


-- =====================================================================
-- Step 2. Practice target: a copy of dim_seller that STORES the hash
--   (the real dw.dim_seller is not touched)
-- =====================================================================
DROP TABLE IF EXISTS dw.dim_seller_demo;

CREATE TABLE dw.dim_seller_demo AS
SELECT seller_key, seller_id, zip_code_prefix, city, state,
       md5(ROW(zip_code_prefix, city, state)::text) AS row_hash   -- stored hash
FROM dw.dim_seller
WHERE seller_key <> -1;

ALTER TABLE dw.dim_seller_demo ADD PRIMARY KEY (seller_id);

SELECT COUNT(*) AS sellers_in_demo FROM dw.dim_seller_demo;


-- =====================================================================
-- Step 3. Backup the 2 sellers we will change, then simulate the source
--   seller A: moves to a new city      → should show as 'changed'
--   seller B: new seller joins Olist   → should show as 'new'
-- =====================================================================
DROP TABLE IF EXISTS staging.sellers_backup_demo;

CREATE TABLE staging.sellers_backup_demo AS
SELECT *
FROM staging.sellers
WHERE seller_id = (SELECT MIN(seller_id) FROM staging.sellers);

UPDATE staging.sellers
SET city = city || ' (moved)'
WHERE seller_id = (SELECT seller_id FROM staging.sellers_backup_demo);

INSERT INTO staging.sellers (seller_id, zip_code_prefix, city, state)
VALUES ('demo_new_seller', '01001', 'sao paulo', 'SP');


-- =====================================================================
-- Step 4. DETECT: compare today's hash with the stored hash
--   Only 2 of ~3,000 sellers come back
-- =====================================================================
SELECT s.seller_id,
       CASE WHEN d.seller_id IS NULL THEN 'new' ELSE 'changed' END AS change_type,
       d.city                                              AS dw_city,
       s.city                                              AS staging_city,
       d.row_hash                                          AS stored_hash,
       md5(ROW(s.zip_code_prefix, s.city, s.state)::text)  AS new_hash
FROM staging.sellers s
LEFT JOIN dw.dim_seller_demo d USING (seller_id)
WHERE d.seller_id IS NULL                                               -- new
   OR d.row_hash <> md5(ROW(s.zip_code_prefix, s.city, s.state)::text); -- changed


-- =====================================================================
-- Step 5. APPLY: upsert ONLY the rows whose hash is different
--   (this is SCD Type 1 — overwrite. )
-- =====================================================================
INSERT INTO dw.dim_seller_demo (seller_key, seller_id, zip_code_prefix, city, state, row_hash)
SELECT COALESCE(d.seller_key,
                (SELECT MAX(seller_key) FROM dw.dim_seller_demo)
                  + ROW_NUMBER() OVER (ORDER BY s.seller_id)),
       s.seller_id, s.zip_code_prefix, s.city, s.state,
       md5(ROW(s.zip_code_prefix, s.city, s.state)::text)
FROM staging.sellers s
LEFT JOIN dw.dim_seller_demo d USING (seller_id)
WHERE d.seller_id IS NULL
   OR d.row_hash <> md5(ROW(s.zip_code_prefix, s.city, s.state)::text)
ON CONFLICT (seller_id) DO UPDATE
SET zip_code_prefix = EXCLUDED.zip_code_prefix,
    city            = EXCLUDED.city,
    state           = EXCLUDED.state,
    row_hash        = EXCLUDED.row_hash;      -- store the new hash for next time

-- Run Step 4 again → 0 rows: target and source match


-- =====================================================================
-- Step 6. Can a hash detect DELETES?
--   Only if staging holds ALL sellers (a full snapshot).
--   With an incremental extract, "missing" could mean "deleted" or just
--   "not changed" — you cannot tell. CDC solves this.
-- =====================================================================
DELETE FROM staging.sellers WHERE seller_id = 'demo_new_seller';   -- seller leaves Olist

SELECT d.seller_id, d.city, 'deleted in source' AS change_type
FROM dw.dim_seller_demo d
LEFT JOIN staging.sellers s USING (seller_id)
WHERE s.seller_id IS NULL;


-- =====================================================================
-- Step 7. Hash vs timestamp: how much did we read?
--   Hash reads EVERY row on both sides to find 2 changes (Step 4).
--   With updated_at we would read only those 2 rows.
-- =====================================================================
SELECT (SELECT COUNT(*) FROM staging.sellers)          AS rows_hashed_in_staging,
       (SELECT COUNT(*) FROM dw.dim_seller_demo)        AS rows_hashed_in_dw,
       2                                                AS rows_that_changed;   -- 1 changed + 1 new


-- =====================================================================
-- Step 8. CLEANUP — put staging back and drop the practice tables
-- =====================================================================
BEGIN;

UPDATE staging.sellers s
SET zip_code_prefix = b.zip_code_prefix,
    city            = b.city,
    state           = b.state
FROM staging.sellers_backup_demo b
WHERE s.seller_id = b.seller_id;

DELETE FROM staging.sellers WHERE seller_id = 'demo_new_seller';

DROP TABLE staging.sellers_backup_demo;
DROP TABLE dw.dim_seller_demo;

COMMIT;

-- Check: 0 rows = staging matches dw.dim_seller again
SELECT s.seller_id
FROM staging.sellers s
LEFT JOIN dw.dim_seller d USING (seller_id)
WHERE d.seller_id IS NULL
   OR md5(ROW(s.zip_code_prefix, s.city, s.state)::text)
   <> md5(ROW(d.zip_code_prefix, d.city, d.state)::text);
