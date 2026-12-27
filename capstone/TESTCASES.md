# Test Cases — Olist Capstone Pipeline

Step-by-step manual test cases for `etl_pipeline.py` / `olist_capstone_etl`.
Run them **in order**: earlier cases build the state later cases need.

**Pre-conditions for every case**

- `staging` and `dw` schemas exist, all `dw.dim_*` / `dw.fact_*` tables created
- `.env` filled: `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`
- Commands run from the project root
- Helper to read the latest run's log:

```sql
SELECT step_name, status, rows_read, rows_loaded, rows_rejected, message
FROM staging.etl_log
WHERE run_id = (SELECT run_id FROM staging.etl_log ORDER BY finished_at DESC LIMIT 1)
ORDER BY started_at;
```

---

## TC-01 · Fresh full load (watermark empty)

**Steps**

```sql
DELETE FROM staging.etl_control WHERE table_name = 'capstone_etl';
```

```bash
python capstone/etl_pipeline.py --run-id tc01
```

**Expected**

- All 11 steps log `SUCCESS` in `etl_log`
- `staging` step message: `staged orders=~99k items=~112k payments=~103k reviews=~99k`
- `INCREMENT: watermark None -> ~99,000 new orders ...`
- `dw.fact_*` populated, `dw.dim_date` covers 2016 → 2018 (+ key `-1` member)

**Verify**

```sql
SELECT 'items' t, count(*) FROM dw.fact_order_items
UNION ALL SELECT 'payments', count(*) FROM dw.fact_payments
UNION ALL SELECT 'reviews',  count(*) FROM dw.fact_reviews;
SELECT min(full_date), max(full_date) FROM dw.dim_date;
SELECT * FROM dw.dim_date WHERE date_key = -1;
```

---

## TC-02 · Idempotent re-run

**Steps** — run the exact same command again:

```bash
python capstone/etl_pipeline.py --run-id tc02
```

**Expected**

- `staging` logs `nothing new after the watermark`, `rows_read = 0`
- All dim/fact/finalize steps succeed with `nothing new` messages
- Zero rows inserted anywhere — dw counts identical to TC-01

**Verify** — same count queries as TC-01: numbers must not change.

---

## TC-03 · Incremental load (new CSV batch)

**Steps**

```bash
python capstone/etl_pipeline.py --run-id tc03 \
    --orders   data/test_increment/orders.csv \
    --items    data/test_increment/order_items.csv \
    --payments data/test_increment/order_payments.csv \
    --reviews  data/test_increment/order_reviews.csv
```

In Airflow instead: trigger `olist_capstone_etl` with config `test_dir = data/test_increment`.

**Expected**

- Log: `INCREMENT: watermark 2018-10-… -> 2 new orders, 3 items, 3 payments, 2 reviews`
- `dw.fact_order_items` +3, `dw.fact_payments` +3, `dw.fact_reviews` +2
- `dim_date` extended to 2019-01-28
- `new_order_0002` (shipped, never delivered) has `delivered_date_key = -1`

**Verify**

```sql
SELECT count(*) FROM dw.fact_order_items WHERE order_id LIKE 'new_order%';   -- 3
SELECT count(*) FROM dw.fact_payments    WHERE order_id LIKE 'new_order%';   -- 3
SELECT count(*) FROM dw.fact_reviews     WHERE review_id LIKE 'new_review%'; -- 2
SELECT max(full_date) FROM dw.dim_date;                                      -- 2019-01-28
SELECT delivered_date_key FROM dw.fact_order_items WHERE order_id='new_order_0002'; -- -1
```

**Then run the same command once more** → `nothing new` — the increment is
one-shot: the watermark already covers Jan 2019.

---

## TC-04 · Gate 1 — wrong schema (renamed column)

> Gate tests need a **full batch**: reset the watermark first, or the run sees
> `nothing new` and the gate never checks rows.

```sql
DELETE FROM staging.etl_control WHERE table_name = 'capstone_etl';
```

**Steps**

```bash
python capstone/etl_pipeline.py --run-id tc04 --items data/corrupted/renamed_column.csv
```

(`renamed_column.csv` has `item_price` instead of `price`.)

**Expected** — `gate1` FAILS: `schema missing=['price']` → `sys.exit(1)`.
Everything downstream skipped in Airflow (`upstream_failed`). Watermark unmoved.

**Verify**

```sql
SELECT step_name, status, message FROM staging.etl_log
ORDER BY finished_at DESC LIMIT 2;   -- capstone_etl.gate1 FAILED, 'bad data: GATE 1 ...'
```

---

## TC-05 · Gate 1 — empty file

**Steps**

```bash
python capstone/etl_pipeline.py --run-id tc05 --items data/corrupted/empty.csv
```

**Expected** — `gate1` FAILS: `not_empty=1` → run stops at the first step.

---

## TC-06 · Gate 2 — duplicate keys stop the run

**Steps**

```bash
python capstone/etl_pipeline.py --run-id tc06 --items data/corrupted/duplicates.csv
```

**Expected** — `staging` step FAILS at Gate 2:
`items: unique(order_id,order_item_id)` is `error` severity → `DataQualityError`.
Staging load never runs → `staging.*` unchanged, watermark unmoved.

**Verify**

```sql
SELECT message FROM staging.etl_log
WHERE status='FAILED' ORDER BY finished_at DESC LIMIT 1;
-- 'bad data: GATE 2 · staging: items: unique(order_id,order_item_id)=...'
```

---

## TC-07 · Gate 2 — quarantine under the limit (run stays green)

**Steps**

```bash
python capstone/etl_pipeline.py --run-id tc07 --items data/corrupted/five_bad_prices.csv
```

**Expected** — `five_bad_prices.csv` has 5 prices out of range (0.01–10,000):

- 5 rows land in `order_items_quarantine` with `dq_reason = bad_price;`
- 5 < limit (10) → run is **GREEN** end to end
- Success email shows a quarantine warning
- The 5 rows never reach `dw.fact_order_items`

**Verify**

```sql
SELECT dq_reason, COUNT(*) FROM staging.order_items_quarantine
WHERE run_id = (SELECT run_id FROM staging.etl_log ORDER BY finished_at DESC LIMIT 1)
GROUP BY dq_reason;                                            -- bad_price; | 5
```

---

## TC-08 · Gate 2 — orphan items (warn only)

> TC-07 was green, so the watermark moved — reset it again for a full batch,
> or the run sees `nothing new` and the orphan check never sees rows.

```sql
DELETE FROM staging.etl_control WHERE table_name = 'capstone_etl';
```

**Steps**

```bash
python capstone/etl_pipeline.py --run-id tc08 --items data/corrupted/unknown_orders.csv
```

**Expected** — items whose `order_id` is not in the orders file:

- Check `items without an order (in the file)` = **warn** (not quarantined —
  they may arrive next run, so they are only counted)
- Run stays green

**Verify**

```sql
SELECT check_name, severity, bad_rows FROM staging.dq_results
WHERE run_id = (SELECT run_id FROM staging.etl_log ORDER BY finished_at DESC LIMIT 1)
  AND check_name LIKE '%without an order%';
```

---

## TC-09 · Task failure + recovery (fact step)

Simulate a broken fact target **after** a clean run:

```sql
ALTER TABLE dw.fact_payments RENAME TO fact_payments_bak;
```

```bash
python capstone/etl_pipeline.py --run-id tc09 \
    --orders data/test_increment/orders.csv --items data/test_increment/order_items.csv \
    --payments data/test_increment/order_payments.csv --reviews data/test_increment/order_reviews.csv
```

Wait — the watermark already covers the test batch, so first reset it to just
before the test window:

```sql
UPDATE staging.etl_control SET last_loaded_ts = '2019-01-01'
WHERE table_name = 'capstone_etl';
```

**Expected**

- `fact_payments` FAILS (`relation "dw.fact_payments" does not exist`)
- `fact_order_items`, `fact_reviews` succeed (parallel siblings unaffected)
- `finalize` never runs → watermark still `2019-01-01`

**Recover**

```sql
ALTER TABLE dw.fact_payments_bak RENAME TO fact_payments;
```

```bash
python capstone/etl_pipeline.py --step fact_payments --run-id tc09
python capstone/etl_pipeline.py --step finalize    --run-id tc09
```

**Verify** — `etl_log` shows FAILED → later SUCCESS for the same `run_id`;
watermark moves to `2019-01-28`; payment rows present in `dw.fact_payments`.

---

## TC-10 · Emails (Mailpit)

**Steps** — trigger `olist_capstone_etl` in Airflow twice:

1. Normal run → check `email_success` task green → Mailpit at
   `http://localhost:8025` shows the success email (rows staged, fact counts,
   quarantine table)
2. A failing run (e.g. TC-06 config) → failure email arrives with the reason
   quoted from `etl_log` — subject `[olist capstone ETL] FAILED at <task>`

**Expected** — both emails present; failure email names the failing task and
the DataQualityError message, not just "exit code 1".

---

## TC-11 · Star-schema analysis (end-to-end proof)

```sql
-- 1. Payment type with the highest total value
SELECT t.payment_type, SUM(p.payment_value) AS total
FROM dw.fact_payments p JOIN dw.dim_payment_type t USING (payment_type_key)
GROUP BY 1 ORDER BY 2 DESC;

-- 2. Average review score per month
SELECT d.year, d.month, AVG(r.review_score)
FROM dw.fact_reviews r JOIN dw.dim_date d ON d.date_key = r.review_date_key
GROUP BY 1, 2 ORDER BY 1, 2;

-- 3. Late delivery rate by customer state
SELECT c.state,
       ROUND(100.0 * COUNT(*) FILTER (WHERE dd.full_date > ed.full_date)
             / COUNT(*), 1) AS late_pct
FROM dw.fact_order_items f
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
JOIN dw.dim_date dd ON dd.date_key = f.delivered_date_key
JOIN dw.dim_date ed ON ed.date_key = f.estimated_date_key
WHERE f.delivered_date_key <> -1
GROUP BY 1 ORDER BY 2 DESC;
```

**Expected** — real numbers back; proves surrogate keys join correctly.

---

## Result checklist

| # | Feature proved | Pass |
|---|---|---|
| TC-01 | Full load, 5 dims + 3 facts, dim_date + `-1` member | ☐ |
| TC-02 | Safe re-run (idempotent) | ☐ |
| TC-03 | Incremental load via watermark | ☐ |
| TC-04 | Gate 1 schema check stops run | ☐ |
| TC-05 | Gate 1 empty-file check stops run | ☐ |
| TC-06 | Gate 2 error check stops run | ☐ |
| TC-07 | Gate 2 warn → quarantine, run green | ☐ |
| TC-08 | Orphan rows = warn, not quarantine | ☐ |
| TC-09 | Fact failure → siblings OK, watermark held, clean recovery | ☐ |
| TC-10 | Failure + success emails | ☐ |
| TC-11 | Star schema answers real questions | ☐ |
