# Olist Capstone Pipeline (all tables)

An incremental ETL pipeline that loads all **8 Olist CSV files** into a PostgreSQL
star schema — **5 dimensions and 3 fact tables**. Transformations are in Python
(pandas), orchestrated by Apache Airflow, and guarded by three data quality gates.

**Highlights**

- **Incremental:** only orders purchased after the last watermark are processed
- **Quality gates:** bad files stop the run; bad rows go to quarantine with a reason
- **Parallel:** 5 dimension loads, then 3 fact loads, run side by side
- **Safe to re-run:** staging is delete + insert, facts upsert, no duplicates
- **Traceable:** every run is recorded under one `run_id` in `etl_log`,
  `dq_results` and the quarantine tables
- **Alerts:** failure emails quote the real reason from the log table

## Architecture

```mermaid
flowchart LR
    CSV["8 Olist CSV files"] --> G1{"Gate 1: files"}
    G1 --> T["Transform + increment (watermark)"]
    T --> G2{"Gate 2: rows"}
    G2 -->|good rows| STG[("staging.*")]
    G2 -->|bad rows| Q[("staging.*_quarantine")]
    STG --> D["5 dimensions in parallel"]
    D --> F["3 facts in parallel + Gate 3"]
    F --> W["finalize: move watermark"]
```

The Airflow DAG `olist_capstone_etl` runs these tasks in order:

```
gate1_raw → gate2_staging
  → [load_dim_customer, load_dim_product, load_dim_seller, load_dim_payment_type, load_dim_date]
  → [load_fact_order_items, load_fact_payments, load_fact_reviews]
  → finalize → summarize → email_success
```

| Task | What it does |
|---|---|
| `gate1_raw` | Checks the 8 CSV files. Loads no data |
| `gate2_staging` | Transforms the new batch, checks it, loads `staging.*` (transaction 1) |
| `load_dim_*` | Read `staging` and add new rows to one dimension each, in parallel |
| `load_fact_*` | Read `staging` + dim keys, load one fact each, Gate 3 checked (one transaction each) |
| `finalize` | All 3 facts green → moves the watermark (last transaction) |
| `summarize` | Collects loaded and quarantined counts for this run |
| `email_success` | Emails the summary |

Each Airflow task is a separate process, so DataFrames cannot pass between them —
`staging.*` is the hand-off.

## Files

```
capstone/
├── etl_pipeline.py         # the ETL engine: 11 steps, run standalone or per step
├── olist_capstone_dag.py   # the Airflow DAG (submission copy)
├── README.md               # this document
└── TESTCASES.md            # step-by-step manual test cases
scripts/capstone/
└── etl_pipeline.py         # the runtime copy Airflow calls (same file)
dags/
└── olist_capstone_dag.py   # the runtime copy Airflow loads (same file)
data/test_increment/        # tiny new-orders batch for the increment demo
sql/recreate_dw.sql         # creates the dw.* star-schema tables
sql/reset_capstone.sql      # wipes staging.* + dw.* for a fresh demo run
```

**Note:** Airflow only loads DAGs from `dags/` and the DAG calls the script at
`/opt/airflow/project/scripts/capstone/etl_pipeline.py` — the `capstone/` copies
are for submission; keep them identical if you edit one. The script finds the
project root by looking for `data/raw`, so it runs correctly from any folder.

## Data model

**Grains** (one row is):

| Fact | One row is | Unique key | Measure |
|---|---|---|---|
| `dw.fact_order_items` | one item in one order | `order_id`, `order_item_id` | `price`, `freight_value` |
| `dw.fact_payments` | one payment for one order | `order_id`, `payment_sequential` | `payment_value` |
| `dw.fact_reviews` | one review for one order | `review_id`, `order_id` | `review_score` |

Dimensions: `dw.dim_customer`, `dw.dim_product`, `dw.dim_seller` (database IDENTITY
keys), `dw.dim_payment_type`, `dw.dim_date` (pipeline-assigned keys;
`date_key = -1` is the "no date yet" member).

Payments and reviews have no `customer_id` — each fact joins `orders` on
`order_id` to get it, then looks up `customer_key`.

## Data quality gates

| Gate | Checks | If a check fails |
|---|---|---|
| **1. Files** | File exists, not empty, required columns, numeric columns numeric | Stop |
| **2. Keys** | IDs unique and not null; dim natural keys unique | Stop |
| **2. Rows** | price/freight/payment ranges, score 1–5, valid status/type/dates, known ids | Quarantine the row |
| **2. Limit** | bad rows ≤ max(1% of batch, 10 rows) | Stop |
| **3. Fact, before insert** | row count and `SUM(measure)` match staging; no `-1` keys where not allowed | Stop and roll back |
| **3. Fact, after insert** | rows inserted = rows expected | Stop and roll back |

When an order is quarantined, its items, payments **and** reviews are quarantined too.

### Monitoring tables

| Table | Contents |
|---|---|
| `staging.etl_control` | The current watermark |
| `staging.etl_log` | One row per step: status, counts, watermark, message |
| `staging.dq_results` | The result of every quality check |
| `staging.*_quarantine` | Rejected rows and the reason |

Evidence tables use a second autocommit connection — they survive rollbacks.
The pipeline reuses the course's shared `staging.*` tables (same shape as the
reference script — created only if they do not exist yet), and keeps its own
watermark row `table_name = 'capstone_etl'` in `staging.etl_control`.

## Getting started

### 1. Database

- Schemas `staging` and `dw` must exist
- `dw.dim_customer`, `dw.dim_product`, `dw.dim_seller`, `dw.dim_payment_type`,
  `dw.dim_date`, `dw.fact_order_items`, `dw.fact_payments`, `dw.fact_reviews`
  with primary keys on the business keys/grains — run `sql/recreate_dw.sql`
  if they are missing; `sql/reset_capstone.sql` wipes everything for a clean run
- `dw.dim_date` may start empty — `load_dim_date` fills the needed range
- All `staging.*` tables are created by the script on first run

### 2. Run without Airflow

```bash
pip install pandas psycopg2-binary python-dotenv
# .env must hold DB_HOST / DB_PORT / DB_NAME / DB_USER / DB_PASSWORD
python capstone/etl_pipeline.py                  # all steps, one run_id
```

One step at a time (same `--run-id` for the steps of one run):

```bash
python capstone/etl_pipeline.py --step gate1         --run-id demo1
python capstone/etl_pipeline.py --step staging       --run-id demo1
python capstone/etl_pipeline.py --step dim_customer  --run-id demo1   # ...all 5 dims
python capstone/etl_pipeline.py --step fact_payments --run-id demo1   # ...all 3 facts
python capstone/etl_pipeline.py --step finalize      --run-id demo1
```

Exit code `0` = success, `1` = failure.

### 3. Run with Airflow

The project folder must be mounted at `/opt/airflow/project`; the image needs
`pandas`, `psycopg2`, `python-dotenv`. Connections: `olist_dw` (Postgres) and
`smtp_default` (e.g. Mailpit at <http://localhost:8025>). Unpause and trigger
`olist_capstone_etl`.

Scheduled daily at **10:00 Asia/Yangon** (`catchup=False`, `max_active_runs=1`,
no retries — a failed quality gate would fail again on the same data).

Trigger-time params:

| Param | Effect |
|---|---|
| `items_file` | replace the order_items CSV for this run (e.g. `data/corrupted/five_bad_prices.csv`) |
| `test_dir` | replace the 4 order-domain CSVs with the files in this folder (e.g. `data/test_increment`) |

## Testing the increment

`data/test_increment/` holds a tiny batch of NEW orders (Jan 2019 — after the
Olist range) with their items, payments and reviews, using existing
customer/product/seller ids so the lookups cannot fail.

```bash
# local: override the 4 order-domain files for this run
python capstone/etl_pipeline.py \
    --orders data/test_increment/orders.csv \
    --items data/test_increment/order_items.csv \
    --payments data/test_increment/order_payments.csv \
    --reviews data/test_increment/order_reviews.csv
```

In Airflow: trigger `olist_capstone_etl` with config `test_dir = data/test_increment`.

Expected: `INCREMENT: watermark <old> -> 2 new orders, 3 items, 3 payments,
2 reviews`, all tasks green, `dw.fact_*` gains exactly those rows, and
`dim_date` extends to 2019-01-28. `new_order_0002` is shipped (no delivery
date) so its `delivered_date_key` is `-1`.

Run it again — the watermark already covers Jan 2019, so `nothing new after
the watermark` and zero rows load: the increment + idempotency proof.

## Testing the quality gates

If data is already loaded, reset the watermark first (dev database only):

```sql
DELETE FROM staging.etl_control WHERE table_name = 'capstone_etl';
```

```bash
python capstone/etl_pipeline.py --items data/corrupted/five_bad_prices.csv
```

Expected: run stays green, the 5 bad items land in
`staging.order_items_quarantine` (5 < the stop limit of 10).

```sql
SELECT dq_reason, COUNT(*) FROM staging.order_items_quarantine
WHERE run_id = (SELECT run_id FROM staging.etl_log ORDER BY finished_at DESC LIMIT 1)
GROUP BY dq_reason;
```

## If a run fails

1. Read the reason in the failure email or `staging.etl_log` (`status='FAILED'`).
2. Fix the cause.
3. Clear the failed task **and its downstream tasks**.
4. If only a `load_dim_*` / `load_fact_*` task failed, staging is intact — the
   CSV files are not read again, and `finalize` will not have moved the watermark.

## Design decisions

- **The watermark moves last, in its own step.** It advances only after all
  three facts succeeded — a failed fact never skips data, and re-runs are safe
  because fact inserts use `ON CONFLICT DO NOTHING`.
- **Orders drive the increment.** Items, payments and reviews follow their
  order: a row whose order is not yet in the batch waits for a later run.
- **Quarantine instead of stopping for every bad row**, but >1% (or >10 rows)
  means the source is probably broken → stop.
- **No automatic retries.** A failed quality check would fail again on the
  same data.
- **Shared `staging.*` names** — same convention as the reference pipeline:
  evidence and working tables live in `staging` and are created `IF NOT EXISTS`;
  the watermark is a dedicated `etl_control` row (`table_name = 'capstone_etl'`),
  so it never interferes with other pipelines' control rows.

## Known limitations

- **Loaded rows are not updated.** Late changes to an order or review are not
  reprocessed (insert-only facts and dims).
- **Late data is missed.** A payment or review arriving after its order's
  watermark window is not loaded.
- **Quarantined rows are not reloaded automatically** — the watermark moves
  past them; they must be fixed and reprocessed.
- **`payment_type` values outside the known set are quarantined** — extend
  `VALID_PAY_TYPES` when new types appear.
