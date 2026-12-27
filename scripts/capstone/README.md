# Olist Data Pipeline (all tables)

An incremental ETL pipeline that loads all **8 files** of the [Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) into a PostgreSQL star schema — **5 dimensions and 3 fact tables**. Transformations are written in Python (pandas), orchestrated by Apache Airflow, and protected by three data quality gates.

**Highlights**

- **Incremental:** only orders purchased after the last watermark are processed
- **Quality gates:** bad files stop the run, and bad rows go to quarantine with a reason
- **Parallel:** 5 dimension loads, then 3 fact loads, run side by side
- **Safe to re-run:** running the pipeline twice does not create duplicates
- **Traceable:** every run is recorded in log, check and quarantine tables under one `run_id`
- **Alerts:** success and failure emails, with the failure reason included

## Architecture

```mermaid
flowchart LR
    CSV["8 Olist CSV files"] --> G1{"Gate 1: files"}
    G1 --> T["Transform with pandas"]
    T --> G2{"Gate 2: rows"}
    G2 -->|good rows| STG[("staging")]
    G2 -->|bad rows| Q[("quarantine")]
    STG --> D["Load 5 dimensions"]
    D --> F["Load 3 facts"]
    F --> G3{"Gate 3: facts"}
    G3 -->|pass| W["finalize: move watermark"]
    G3 -->|fail| R["Rollback"]
```

The Airflow DAG `olist_capstone_etl` runs these tasks in order:

```
gate1_raw → gate2_staging
  → [ load_dim_customer, load_dim_product, load_dim_seller, load_dim_payment_type, load_dim_date ]
  → [ load_fact_order_items, load_fact_payments, load_fact_reviews ]
  → finalize → summarize → email_success
```

| Task | What it does |
|---|---|
| `gate1_raw` | Checks the 8 CSV files. Loads no data |
| `gate2_staging` | Transforms the new rows, checks them, and loads `staging` (transaction 1) |
| `load_dim_*` (5 tasks) | Read `staging` and add new rows to one dimension each, in parallel (one transaction each) |
| `load_fact_*` (3 tasks) | Read `staging` + dimension keys, load one fact each, Gate 3 checked, in parallel (one transaction each) |
| `finalize` | All 3 facts green → moves the watermark (last transaction) |
| `summarize` | Collects the loaded and quarantined row counts for this run |
| `email_success` | Emails the summary |

Each Airflow task is a separate process, so DataFrames cannot be passed from one task to the next. `staging` is the hand-off between them.

**Schedule:** every day at 10:00 (Asia/Yangon), one active run at a time, no catch-up.

## Tech stack

Python · pandas · psycopg2 · PostgreSQL · Apache Airflow 3 · Docker Compose · Mailpit (local email testing)

## Project structure

```
.
├── dags/
│   └── olist_capstone_dag.py      # Airflow DAG
├── scripts/
│   ├── etl_pipeline.py            # the ETL: gate1, staging, dim_*, fact_*, finalize steps
│   └── capstone/
│       ├── README.md              # this document
│       ├── TESTCASES.md           # step-by-step manual test cases
│       └── ERDiagram.png          # the star schema
├── sql/
│   ├── recreate_dw.sql            # creates the dw.* star-schema tables
│   └── reset_capstone.sql         # wipes staging.* + dw.* for a fresh demo run
├── data/
│   ├── raw/                       # the 8 Olist CSV files (not committed)
│   ├── corrupted/                 # bad files for testing the gates
│   └── test_increment/            # tiny new-orders batch for the increment demo
├── logs/                          # created automatically (not committed)
├── docker-compose.yaml
├── .env                           # your settings (not committed)
└── README.md
```

## Data model

![Star schema: fact_order_items, fact_payments, fact_reviews linked to dim_customer, dim_product, dim_seller, dim_payment_type, dim_date](ERDiagram.png)

**Grains** (one row is):

| Fact | One row is | Unique key | Measure |
|---|---|---|---|
| `dw.fact_order_items` | one item in one order | `order_id`, `order_item_id` | `price`, `freight_value` |
| `dw.fact_payments` | one payment for one order | `order_id`, `payment_sequential` | `payment_value` |
| `dw.fact_reviews` | one review for one order | `review_id`, `order_id` | `review_score` |

- `dim_date` is used four times in the facts: purchase, delivered and estimated dates on items, plus purchase and review dates on payments and reviews.
- `delivered_date_key = -1` means the order has not been delivered; `-1` is the "unknown / not yet" member of every dimension.
- `customer_id` is different for every order. Use `customer_unique_id` to count real customers.
- Payments and reviews have no `customer_id` — each fact joins `orders` on `order_id` to get it, then looks up `customer_key`.
- `dim_customer`, `dim_product`, `dim_seller` use database IDENTITY keys; `dim_payment_type` and `dim_date` keys are assigned by the pipeline (`date_key` = YYYYMMDD smart key).

## Data quality gates

| Gate | Checks | If a check fails |
|---|---|---|
| **1. Files** | File exists, is not empty, has the required columns, and numeric columns are numeric | Stop |
| **2. Keys** | IDs are unique and not null; dimension natural keys unique | Stop |
| **2. Rows** | Price (0.01–10,000), freight and payment ranges, review score 1–5, valid status/type/dates; known customer, product and seller ids | Quarantine the row |
| **2. Limit** | Bad rows are no more than 1% of the batch, or 10 rows, whichever is larger | Stop |
| **3. Fact, before insert** | Row count and `SUM(measure)` match staging; no `-1` keys where not allowed | Stop and roll back |
| **3. Fact, after insert** | Rows inserted = rows expected | Stop and roll back |

When an order is quarantined, its items, payments **and** reviews are quarantined too.

### Monitoring tables

| Table | Contents |
|---|---|
| `staging.etl_control` | The current watermark (row `table_name = 'capstone_etl'`) |
| `staging.etl_log` | One row per step: status, row counts, watermark and message |
| `staging.dq_results` | The result of every quality check |
| `staging.orders_quarantine`, `staging.order_items_quarantine`, `staging.order_payments_quarantine`, `staging.order_reviews_quarantine` | Rejected rows and the reason |

Logs, check results and quarantined rows use a separate database connection, so they are kept even when a step rolls back.

## Getting started

### Prerequisites

- Docker and Docker Compose
- Python 3
- A PostgreSQL database

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd <your-repo-folder>
```

### 2. Download the data

Download the dataset from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and put these files in `data/raw/`:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`
- `product_category_name_translation.csv`

### 3. Create the `.env` file

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=olist_dw
DB_USER=your_user
DB_PASSWORD=your_password
DATA_DIR=data/raw
```

Never commit this file.

### 4. Create the database tables

```bash
psql -d olist_dw -f sql/recreate_dw.sql
```

This creates:

- Schemas `staging` and `dw`
- `dw.dim_customer`, `dw.dim_product`, `dw.dim_seller`, `dw.dim_payment_type`, `dw.dim_date`
- `dw.fact_order_items`, `dw.fact_payments`, `dw.fact_reviews`
- the `-1` "unknown" members and the `dim_date` calendar (2016–2018)

All `staging.*` working and monitoring tables are created by the script itself on the first run. To wipe staging and dw for a fresh demo run, use `sql/reset_capstone.sql`.

### 5. Run without Airflow

```bash
pip install pandas psycopg2-binary python-dotenv
python scripts/etl_pipeline.py
```

To run one step at a time, use the same `--run-id` for all of them:

```bash
python scripts/etl_pipeline.py --step gate1           --run-id demo1
python scripts/etl_pipeline.py --step staging         --run-id demo1
python scripts/etl_pipeline.py --step dim_customer    --run-id demo1   # ...all 5 dims
python scripts/etl_pipeline.py --step fact_payments   --run-id demo1   # ...all 3 facts
python scripts/etl_pipeline.py --step finalize        --run-id demo1
```

Exit code `0` means success and `1` means failure.

### 6. Run with Airflow

```bash
docker compose up -d
```

The project folder must be mounted at `/opt/airflow/project`, and the Airflow image needs `pandas`, `psycopg2` and `python-dotenv`.

In the Airflow UI, create two connections:

| Connection ID | Type | Settings |
|---|---|---|
| `olist_dw` | Postgres | Host `host.docker.internal`, plus your port, database, user and password |
| `smtp_default` | SMTP | Your mail server, for example Mailpit |

Then unpause and trigger `olist_capstone_etl`. With Mailpit, read the emails at <http://localhost:8025>.

Trigger-time params (optional):

| Param | Effect |
|---|---|
| `items_file` | Replace the order_items CSV for this run (e.g. `data/corrupted/five_bad_prices.csv`) |
| `test_dir` | Replace the 4 order-domain CSVs with the files in this folder (e.g. `data/test_increment`) |

## Testing the increment

`data/test_increment/` holds a tiny batch of NEW orders (January 2019 — after the Olist range) with their items, payments and reviews, using existing customer/product/seller ids so the lookups cannot fail.

```bash
python scripts/etl_pipeline.py \
    --orders   data/test_increment/orders.csv \
    --items    data/test_increment/order_items.csv \
    --payments data/test_increment/order_payments.csv \
    --reviews  data/test_increment/order_reviews.csv
```

In Airflow: trigger `olist_capstone_etl` with `test_dir = data/test_increment`.

**Expected:** `INCREMENT: watermark <old> -> 2 new orders, 3 items, 3 payments, 2 reviews`, all tasks green, `dw.fact_*` gains exactly those rows, and `dim_date` extends to 2019-01-28. `new_order_0002` is shipped (no delivery date) so its `delivered_date_key` is `-1`.

Run it again — the watermark already covers January 2019, so `nothing new after the watermark` and zero rows load: the increment + idempotency proof.

## Testing the quality gates

If the data is already loaded, the watermark must be moved back first. Otherwise there are no new orders, and Gate 2 has nothing to check.

**1. Reset the watermark (development database only):**

```sql
DELETE FROM staging.etl_control WHERE table_name = 'capstone_etl';
```

This is safe for the fact tables, because rows that are already loaded are skipped.

**2. Run with the test file:**

```bash
python scripts/etl_pipeline.py --items data/corrupted/five_bad_prices.csv
```

In Airflow, trigger the DAG with `items_file = data/corrupted/five_bad_prices.csv`.

**Expected:** the run succeeds, and the 5 bad items go to quarantine because 5 is below the stop limit.

**3. Check the result:**

```sql
SELECT dq_reason, COUNT(*)
FROM staging.order_items_quarantine
WHERE run_id = (SELECT run_id FROM staging.etl_log ORDER BY finished_at DESC LIMIT 1)
GROUP BY dq_reason;
```

## If a run fails

1. Read the reason in the failure email or in `staging.etl_log`.
2. Fix the cause.
3. In Airflow, clear the failed task **and its downstream tasks**.

If only a `load_dim_*` or `load_fact_*` task failed, the staging data is still there, so the CSV files are not read again, and `finalize` will not have moved the watermark. Re-run just that task and `finalize`.

## Example analysis

**Monthly revenue**

```sql
SELECT date_trunc('month', d.full_date)::date AS month,
       SUM(f.price)                           AS revenue,
       COUNT(DISTINCT f.order_id)             AS orders
FROM dw.fact_order_items f
JOIN dw.dim_date d ON d.date_key = f.purchase_date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1
ORDER BY 1;
```

**Payment type totals**

```sql
SELECT t.payment_type, COUNT(*) AS payments, SUM(p.payment_value) AS total
FROM dw.fact_payments p
JOIN dw.dim_payment_type t USING (payment_type_key)
GROUP BY 1
ORDER BY total DESC;
```

**Average review score per month**

```sql
SELECT d.year, d.month, ROUND(AVG(r.review_score), 2) AS avg_score
FROM dw.fact_reviews r
JOIN dw.dim_date d ON d.date_key = r.review_date_key
GROUP BY 1, 2
ORDER BY 1, 2;
```

**Late delivery rate by customer state** (compares dates, not times)

```sql
SELECT c.state,
       COUNT(DISTINCT f.order_id) AS delivered_orders,
       ROUND(100.0 * COUNT(DISTINCT f.order_id)
                     FILTER (WHERE dd.full_date > ed.full_date)
             / COUNT(DISTINCT f.order_id), 1) AS late_pct
FROM dw.fact_order_items f
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
JOIN dw.dim_date dd    ON dd.date_key = f.delivered_date_key
JOIN dw.dim_date ed    ON ed.date_key = f.estimated_date_key
WHERE f.delivered_date_key <> -1
  AND f.estimated_date_key <> -1
GROUP BY c.state
ORDER BY late_pct DESC;
```

## Design decisions

- **The watermark moves last, in its own step.** The three facts run in parallel transactions, so `finalize` advances the watermark only after all three succeeded — a failed fact never skips data, and re-runs are safe because fact inserts use `ON CONFLICT DO NOTHING`.
- **Orders drive the increment.** Items, payments and reviews follow their order: a row whose order is not yet in the batch waits for a later run.
- **Dimensions load before the facts, in separate tasks.** The facts need their surrogate keys. If a fact load fails, the new dimension rows stay, and the next run skips them.
- **Quarantine instead of stopping for every bad row.** A few typing errors should not block a whole load, but many errors usually mean the source is broken.
- **The minimum limit is 10 bad rows.** In a small batch, 1% could be less than one row, so a single error would stop the run.
- **No automatic retries.** A failed quality check would fail again with the same data.
- **Shared `staging.*` names.** Same convention as the reference pipeline: evidence and working tables live in `staging` and are created `IF NOT EXISTS`; the watermark is a dedicated `etl_control` row (`table_name = 'capstone_etl'`), so it never interferes with other pipelines' control rows.

## Known limitations

- **Loaded rows are not updated.** Late changes to an order, payment or review are not reprocessed (insert-only facts and dimensions).
- **Late data is missed.** A payment or review arriving after its order's watermark window is not loaded.
- **Quarantined rows are not reloaded automatically.** The watermark moves past them, so they must be corrected and reprocessed.
- **Invalid purchase dates are quarantined only on the first full load.** In later incremental runs, those orders are skipped without being recorded.
- **`payment_type` values outside the known set are quarantined.** Extend `VALID_PAY_TYPES` in the script when new types appear.

## Next steps

- Record orders with an invalid purchase date on every run
- Reprocess a recent window of orders to pick up late data and status changes
- Add a process for reloading corrected quarantine rows
- Add automated tests for the transformations and quality rules

## Data source

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), published on Kaggle. See the dataset page for its licence.
