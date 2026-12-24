# olist-de-capstone
# `olist_dw_dag.py` — Olist Star Schema with the TaskFlow API

**Data Engineering Fundamentals · Module 6 · Week 11 · Day 2**

An Airflow DAG that loads **5 dimensions** and **3 fact tables** for the Olist
data warehouse. Dimensions run in parallel, then the facts run in parallel.
Built from `simple_etl_dag.py` and extended with `fact_payments`,
`fact_reviews`, and a `dim_payment_type` dimension.

## Task flow

```mermaid
flowchart LR
    C["check_tables"] --> E["extract"] --> T["transform"]
    T --> D1["load_dim_customer"]
    T --> D2["load_dim_product"]
    T --> D3["load_dim_seller"]
    T --> D4["load_dim_payment_type"]
    T --> D5["load_dim_date"]
    D1 & D2 & D3 & D4 & D5 --> F1["load_fact_order_items"]
    D1 & D2 & D3 & D4 & D5 --> F2["load_fact_payments"]
    D1 & D2 & D3 & D4 & D5 --> F3["load_fact_reviews"]
    F1 & F2 & F3 --> K["check_load"]
```

| Task | Layer | What it does |
|---|---|---|
| 0. `check_tables` | all | Verifies schemas, tables, columns, keys **before** touching data |
| 1. `extract` | raw | Copies `raw.*` to `staging.airflow_*_raw`, unchanged, as TEXT |
| 2. `transform` | staging | Cleans the data and shapes 5 dims + 3 facts |
| 3. `load_dim_*` | dw | Loads the 5 dimensions, **in parallel** |
| 4. `load_fact_*` | dw | Swaps business ids for surrogate keys, loads the 3 facts, **in parallel** |
| 5. `check_load` | dw | Compares staging vs dw row counts and measure totals |

## Star schema

Dimensions:

| Table | Business key | Surrogate key made by |
|---|---|---|
| `dw.dim_customer` | `customer_id` | database (IDENTITY) |
| `dw.dim_product` | `product_id` | database (IDENTITY) |
| `dw.dim_seller` | `seller_id` | database (IDENTITY) |
| `dw.dim_payment_type` | `payment_type` | pipeline (1, 2, 3…) |
| `dw.dim_date` | `date_key` | pipeline (`2018-01-31` → `20180131`) |

Facts — the grain decisions:

| Fact table | One row is | Unique key | Measure |
|---|---|---|---|
| `dw.fact_order_items` | One item in one order | `order_id`, `order_item_id` | `price`, `freight_value` |
| `dw.fact_payments` | One payment for one order | `order_id`, `payment_sequential` | `payment_value` |
| `dw.fact_reviews` | One review for one order | `review_id`, `order_id` | `review_score` |

Grain choices, in my own words:

- **`order_id` alone cannot be a fact key.** One order has many items and
  many payments, so the item id and payment sequence are part of the key.
- **`review_id` alone is not unique either.** The same review id appears for
  more than one order, so the key is `review_id` + `order_id`.
- **Payments and reviews have no `customer_id`.** Each fact joins `orders`
  on `order_id` first, then looks up `customer_key` in `dim_customer`.
- **`dim_payment_type` has no natural surrogate key** in the source, so the
  pipeline assigns one (sorted, starting at 1).
- **Missing dates point to a real row.** `date_key = -1` is an actual
  member of `dim_date` ("no date yet"), so facts never need a NULL key.

## How it works

### `check_tables` — fail fast

Before any data moves, it checks that `staging` exists, all `raw` and `dw`
tables exist with the right columns, surrogate key columns are
IDENTITY/SERIAL, and every business key has a PRIMARY KEY or UNIQUE
constraint. Any problem raises `ValueError` — the DAG stops instead of
loading into a broken schema.

### `extract` — raw → staging, as-is

Reads each `raw` table, casts every column to TEXT, and rebuilds
`staging.airflow_<name>_raw` (DROP + CREATE + INSERT). Rebuild, not append —
so a second run cannot create duplicates.

### `transform` — clean and shape

- Trims whitespace, converts empty strings to NULL.
- Builds `dim_customer` / `dim_seller` (renamed columns, upper-case states).
- Builds `dim_product` with the English category joined in.
- Cleans `orders` once and shares the result with all three facts:
  timestamps become dates, `date_key` ints are derived, duplicates drop.
- Each fact INNER JOINs `orders` — rows without a valid order are dropped
  and the count is logged.
- Builds `dim_payment_type` from the distinct types found in the data.
- Builds `dim_date` covering every day from the first order to the last
  known date, **plus** the `date_key = -1` "no date" member.
- Writes `staging.airflow_dim_*` and `staging.airflow_fact_*`.

### `load_dim` / `load_fact` — staging → dw

- `load_dim(name)` upserts into `dw.dim_<name>` with
  `INSERT … ON CONFLICT DO UPDATE`. With `UPDATE_DIMS = False` only new
  business keys are inserted — existing rows are never touched.
- `load_fact(name)` merges each fact with `dw.dim_*` to swap business ids
  for surrogate keys. If any row finds no key the task fails — no orphan
  fact rows.
- NULL date keys become `-1`, pointing at the "no date" member.

### `check_load` — prove it worked

For every fact: `COUNT(*)` and `SUM(measure)` in staging must equal the same
values joined back in `dw`. A mismatch fails the run.

## Rules followed

- **TaskFlow API only** — every task is `@task`.
- **No DataFrames between tasks** — all hand-off goes through staging
  tables; tasks return small values like row counts.
- **Safe to run twice** — staging is rebuilt, `dw` is upserted, so a second
  run adds no duplicates.
- **Checks raise errors** — `print` alone never decides success.
- **No passwords in code** — everything goes through the `olist_dw`
  Airflow connection.

## Common mistakes avoided

| Mistake | How this DAG avoids it |
|---|---|
| `review_id` alone as the fact key | Key is `review_id` + `order_id` |
| `order_id` alone as the payment key | Key is `order_id` + `payment_sequential` |
| Joining facts to each other on `order_id` | Facts never join each other — each joins `orders` and dims only |
| Loading facts before dims finish | `dims >> fact` dependency: every fact waits for all 5 dims |
| `list >> list` (`dims >> facts`) | Not allowed in Airflow — the `for fact in facts: dims >> fact` loop wires each pair |

## Check the result

Run the DAG **twice** — counts must be identical after both runs:

```sql
SELECT 'fact_order_items' AS table_name, COUNT(*) FROM dw.fact_order_items
UNION ALL SELECT 'fact_payments',    COUNT(*) FROM dw.fact_payments
UNION ALL SELECT 'fact_reviews',     COUNT(*) FROM dw.fact_reviews;
```

Useful answers from the star schema:

```sql
-- 1. Payment type with the highest total value
SELECT t.payment_type, SUM(p.payment_value) AS total
FROM dw.fact_payments p
JOIN dw.dim_payment_type t ON t.payment_type_key = p.payment_type_key
GROUP BY t.payment_type ORDER BY total DESC;

-- 2. Average review score per month
SELECT d.year, d.month, d.month_name, AVG(r.review_score) AS avg_score
FROM dw.fact_reviews r
JOIN dw.dim_date d ON d.date_key = r.review_date_key
GROUP BY d.year, d.month, d.month_name ORDER BY d.year, d.month;

-- 3. Five customer states with the lowest average review score
SELECT c.state, AVG(r.review_score) AS avg_score
FROM dw.fact_reviews r
JOIN dw.dim_customer c ON c.customer_key = r.customer_key
GROUP BY c.state ORDER BY avg_score LIMIT 5;
```
