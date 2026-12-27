"""
capstone/etl_pipeline.py · Capstone ETL in pure Python (pandas) · 11 steps for Airflow
======================================================================================
Extract the 8 Olist CSV files, transform and check them with pandas, load staging,
then build the star schema (5 dims + 3 facts) FROM STAGING, incrementally.

  STEP 1  gate1        GATE 1  raw      each FILE: exists, not empty, schema      -> fail fast
  STEP 2  staging      TRANSFORM        rename, strip, lower, dates, derived cols
                       INCREMENT        only orders purchased after the watermark
                       GATE 2  staging  the ROWS: keys -> stop · bad rows -> quarantine
                                        order cascade: items/payments/reviews too
                       LOAD             staging.* (ONE transaction)
                       PLAN             watermark_from / watermark_to -> etl_log
  STEP 3  dim_customer / dim_product / dim_seller / dim_payment_type / dim_date
                                        one step per dimension, run in parallel
  STEP 4  fact_order_items / fact_payments / fact_reviews   one step per fact, parallel
                       READ             this batch from staging + dim keys
                       GATE 3  dw       row count, SUM(measure), no -1 keys
                       LOAD             dw.fact_*  (ON CONFLICT DO NOTHING)
  STEP 5  finalize     WATERMARK        moves only after all 3 facts succeeded

Why staging is read back: each Airflow task is its own process, so the DataFrames of
step 2 are gone in steps 3-5. staging.* is the hand-off between transactions.
Tables reuse the course's shared staging.* names (same shape as the reference
pipeline); each is created only if it does not exist yet, and the watermark lives
in its own staging.etl_control row (table_name = 'capstone_etl').

etl_log, dq_results and quarantine use a second connection (autocommit),
so they are kept even when a step rolls back.

Run (from the project root):
    python capstone/etl_pipeline.py                          # all steps, one run_id
    python capstone/etl_pipeline.py --step staging --run-id abc
    python capstone/etl_pipeline.py --step dim_customer --run-id abc
    python capstone/etl_pipeline.py --step fact_payments --run-id abc
    python capstone/etl_pipeline.py --step finalize --run-id abc
    python capstone/etl_pipeline.py --items data/corrupted/five_bad_prices.csv
The steps of one run must share the same --run-id (Airflow passes {{ run_id }}).
Exit code 0 = success, 1 = failed (Airflow marks the task red).
Re-running is safe: staging is delete + insert, fact rows already in dw are skipped.
"""
import argparse
import logging
import os
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from pathlib import Path

import pandas as pd
import psycopg2
from dotenv import load_dotenv
from psycopg2.extras import execute_values

# =====================================================================
# Config
# =====================================================================
# walk up to the project root (the folder that holds data/raw) — the same file
# works whether it lives in capstone/, scripts/, or scripts/capstone/
BASE_DIR = next(
    (p for p in Path(__file__).resolve().parents if (p / "data" / "raw").exists()),
    Path(__file__).resolve().parent.parent,
)
load_dotenv(BASE_DIR / ".env")
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")

FILES = {
    "orders":     DATA_DIR / "olist_orders_dataset.csv",
    "items":      DATA_DIR / "olist_order_items_dataset.csv",
    "payments":   DATA_DIR / "olist_order_payments_dataset.csv",
    "reviews":    DATA_DIR / "olist_order_reviews_dataset.csv",
    "customers":  DATA_DIR / "olist_customers_dataset.csv",
    "products":   DATA_DIR / "olist_products_dataset.csv",
    "sellers":    DATA_DIR / "olist_sellers_dataset.csv",
    "categories": DATA_DIR / "product_category_name_translation.csv",
}

# columns each raw file must have (Gate 1) and the numeric ones
REQUIRED = {
    "orders":     ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                   "order_approved_at", "order_delivered_carrier_date",
                   "order_delivered_customer_date", "order_estimated_delivery_date"],
    "items":      ["order_id", "order_item_id", "product_id", "seller_id",
                   "shipping_limit_date", "price", "freight_value"],
    "payments":   ["order_id", "payment_sequential", "payment_type",
                   "payment_installments", "payment_value"],
    "reviews":    ["review_id", "order_id", "review_score",
                   "review_comment_title", "review_comment_message",
                   "review_creation_date", "review_answer_timestamp"],
    "customers":  ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                   "customer_city", "customer_state"],
    "products":   ["product_id", "product_category_name", "product_weight_g",
                   "product_length_cm", "product_height_cm", "product_width_cm",
                   "product_photos_qty"],
    "sellers":    ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "categories": ["product_category_name", "product_category_name_english"],
}
NUMERIC = {
    "items":    ["order_item_id", "price", "freight_value"],
    "payments": ["payment_sequential", "payment_installments", "payment_value"],
    "reviews":  ["review_score"],
}

STEP_NAME = "capstone_etl"                    # etl_log.step_name = capstone_etl.<step>
DIM_STEPS = ("dim_customer", "dim_product", "dim_seller", "dim_payment_type", "dim_date")
FACT_STEPS = ("fact_order_items", "fact_payments", "fact_reviews")
STEPS = ("gate1", "staging", *DIM_STEPS, *FACT_STEPS, "finalize")
CONTROL_KEY = os.getenv("CONTROL_KEY", "capstone_etl")   # row in staging.etl_control
MAX_BAD_SHARE = 0.01                                       # > 1% bad rows -> stop
MIN_BAD_ROWS = 10     # a small batch makes 1% < 1 row: one typo would stop the whole run


def limit(gate, label, n_bad, n_total):
    allowed = max(MIN_BAD_ROWS, MAX_BAD_SHARE * n_total)
    if n_bad > allowed:
        raise DataQualityError(
            f"{gate}: {label} {n_bad:,} bad rows ({n_bad / n_total:.1%}) > {allowed:,.0f} allowed")

PRICE_RANGE = (0.01, 10_000)
VALID_STATUSES = {"created", "approved", "invoiced", "processing",
                  "shipped", "delivered", "canceled", "unavailable"}
VALID_PAY_TYPES = {"credit_card", "boleto", "voucher", "debit_card", "not_defined"}
SCORE_RANGE = (1, 5)
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"                          # 2017-10-02 10:56:33
UNKNOWN_KEY = -1                                           # "no date yet" / missing member

# ---------- Logging ----------
(BASE_DIR / "logs").mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.FileHandler(BASE_DIR / "logs" / "capstone_etl.log"),
              logging.StreamHandler()],
)
log = logging.getLogger("capstone_etl")


class DataQualityError(Exception):
    """The data broke a quality rule. Not a bug in our code."""


@dataclass
class CheckResult:
    name: str
    severity: str        # "error" = stop the run · "warn" = quarantine / record and continue
    bad_rows: int        # 0 = pass


# =====================================================================
# Database helpers (plumbing)
# =====================================================================
def get_conn():
    # OLIST_DB_HOST first: inside Airflow's containers DB_HOST is used by the
    # image's own entrypoint (metadata DB / redis check), so it must not be overridden
    return psycopg2.connect(
        host=os.getenv("OLIST_DB_HOST") or os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
    )


SETUP_SQL = """
CREATE SCHEMA IF NOT EXISTS staging;

-- evidence tables ----------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.dq_results (
    dq_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id     UUID,
    check_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    severity   TEXT NOT NULL CHECK (severity IN ('error', 'warn')),
    bad_rows   BIGINT NOT NULL,
    passed     BOOLEAN GENERATED ALWAYS AS (bad_rows = 0) STORED,
    checked_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging.etl_log (
    log_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id        UUID,
    step_name     TEXT NOT NULL,
    started_at    TIMESTAMP,
    finished_at   TIMESTAMP,
    status        TEXT NOT NULL,
    rows_read     BIGINT,
    rows_loaded   BIGINT,
    rows_rejected BIGINT,
    watermark_from TIMESTAMP,
    watermark_to   TIMESTAMP,
    message       TEXT
);
CREATE TABLE IF NOT EXISTS staging.etl_control (
    table_name     TEXT PRIMARY KEY,
    last_loaded_ts TIMESTAMP
);

-- quarantine: the row exactly as it arrived (all TEXT) + the reason -----
CREATE TABLE IF NOT EXISTS staging.orders_quarantine (
    order_id TEXT, customer_id TEXT, order_status TEXT,
    order_purchase_timestamp TEXT, order_approved_at TEXT,
    order_delivered_carrier_date TEXT, order_delivered_customer_date TEXT,
    order_estimated_delivery_date TEXT,
    dq_reason TEXT NOT NULL, run_id UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging.order_items_quarantine (
    order_id TEXT, order_item_id TEXT, product_id TEXT, seller_id TEXT,
    shipping_limit_date TEXT, price TEXT, freight_value TEXT,
    dq_reason TEXT NOT NULL, run_id UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging.order_payments_quarantine (
    order_id TEXT, payment_sequential TEXT, payment_type TEXT,
    payment_installments TEXT, payment_value TEXT,
    dq_reason TEXT NOT NULL, run_id UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging.order_reviews_quarantine (
    review_id TEXT, order_id TEXT, review_score TEXT,
    review_comment_title TEXT, review_comment_message TEXT,
    review_creation_date TEXT, review_answer_timestamp TEXT,
    dq_reason TEXT NOT NULL, run_id UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);

-- this batch's working tables (the hand-off between tasks) -------------
CREATE TABLE IF NOT EXISTS staging.orders (
    order_id TEXT, customer_id TEXT, order_status TEXT,
    purchase_ts TIMESTAMP, approved_ts TIMESTAMP, delivered_carrier_ts TIMESTAMP,
    delivered_customer_ts TIMESTAMP, estimated_delivery_ts TIMESTAMP,
    delivery_days INTEGER, is_late BOOLEAN
);
CREATE TABLE IF NOT EXISTS staging.order_items (
    order_id TEXT, order_item_id INTEGER, product_id TEXT, seller_id TEXT,
    shipping_limit_ts TIMESTAMP, price NUMERIC, freight_value NUMERIC,
    total_amount NUMERIC
);
CREATE TABLE IF NOT EXISTS staging.order_payments (
    order_id TEXT, payment_sequential INTEGER, payment_type TEXT,
    payment_installments INTEGER, payment_value NUMERIC
);
CREATE TABLE IF NOT EXISTS staging.order_reviews (
    review_id TEXT, order_id TEXT, review_score INTEGER, has_comment BOOLEAN,
    review_creation_ts TIMESTAMP, review_answer_ts TIMESTAMP,
    answer_hours NUMERIC
);

-- dimension sources for this batch -------------------------------------
CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id TEXT, customer_unique_id TEXT,
    zip_code_prefix TEXT, city TEXT, state CHAR(2)
);
CREATE TABLE IF NOT EXISTS staging.products (
    product_id TEXT, category_pt TEXT, category_en TEXT, weight_g INTEGER,
    length_cm INTEGER, height_cm INTEGER, width_cm INTEGER,
    product_photos_qty INTEGER
);
-- an older staging.products may exist with photos_qty instead
ALTER TABLE staging.products ADD COLUMN IF NOT EXISTS product_photos_qty INTEGER;
CREATE TABLE IF NOT EXISTS staging.sellers (
    seller_id TEXT, zip_code_prefix TEXT, city TEXT, state CHAR(2)
);
"""


def to_rows(df):
    """DataFrame -> list of tuples, NaN/NaT/NA -> None (SQL NULL)."""
    clean = df.astype(object).where(df.notna(), None)
    return list(clean.itertuples(index=False, name=None))


def insert_df(cur, table, df, suffix=""):
    """Insert a whole DataFrame. Returns how many rows Postgres really inserted."""
    if df.empty:
        return 0
    cols = ", ".join(df.columns)
    sql = f"INSERT INTO {table} ({cols}) VALUES %s {suffix} RETURNING 1"
    return len(execute_values(cur, sql, to_rows(df), page_size=10_000, fetch=True))


def read_sql(cur, sql, params=None):
    """Run a SELECT and return a DataFrame."""
    cur.execute(sql, params)
    return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


# =====================================================================
# Check results: show -> store -> decide
# =====================================================================
def show(results, gate):
    for r in results:
        mark = "PASS" if r.bad_rows == 0 else ("WARN" if r.severity == "warn" else "FAIL")
        log.info(f"  {gate:<17} {r.name:<46} {r.severity:<6} {r.bad_rows:>8,}  {mark}")


def save_results(log_conn, run_id, table_name, results):
    with log_conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO staging.dq_results
                (run_id, check_name, table_name, severity, bad_rows)
            VALUES %s""",
            [(run_id, r.name, table_name, r.severity, r.bad_rows) for r in results])


def stop_on_errors(results, gate):
    failed = [f"{r.name}={r.bad_rows}" for r in results
              if r.severity == "error" and r.bad_rows > 0]
    if failed:
        raise DataQualityError(f"{gate}: " + "; ".join(failed))


def check(log_conn, run_id, gate, table_name, results):
    show(results, gate)
    save_results(log_conn, run_id, table_name, results)
    stop_on_errors(results, gate)


def save_quarantine(log_conn, run_id, table, bad_raw):
    if bad_raw.empty:
        return
    with log_conn.cursor() as cur:
        insert_df(cur, table, bad_raw.astype("string").assign(run_id=run_id))


def log_run(log_conn, run_id, step, started, status, s):
    """One etl_log row per step. For 'staging', watermark_to is the PLAN for later steps."""
    with log_conn.cursor() as cur:
        cur.execute("""
            INSERT INTO staging.etl_log
                (run_id, step_name, started_at, finished_at, status,
                 rows_read, rows_loaded, rows_rejected, watermark_from, watermark_to, message)
            VALUES (%s, %s, %s, now(), %s, %s, %s, %s, %s, %s, %s)""",
            (run_id, f"{STEP_NAME}.{step}", started, status,
             s["rows_read"], s["rows_loaded"], s["rows_rejected"],
             s["wm_from"], s["wm_to"], s["message"][:1000] if s["message"] else None))


# =====================================================================
# EXTRACT + GATE 1 · raw — is each FILE usable at all?        -> fail fast
# =====================================================================
def gate1_raw(log_conn, run_id, name, path, save=True):
    """save=False: step 2 re-reads the files; check again but do not log Gate 1 twice."""
    gate = "GATE 1 · raw"
    fname = Path(path).name
    if not Path(path).exists():                                   # upstream outage
        raise DataQualityError(f"{gate}: file not found: {path}")

    df = pd.read_csv(path)
    required, numeric = REQUIRED[name], NUMERIC.get(name, [])
    missing = [c for c in required if c not in df.columns]
    not_num = [c for c in numeric if len(df) and c in df.columns
               and not pd.api.types.is_numeric_dtype(df[c])]

    results = [
        CheckResult(f"{fname}: not_empty",              "error", 1 if len(df) == 0 else 0),
        CheckResult(f"{fname}: schema missing columns", "error", len(missing)),
        CheckResult(f"{fname}: schema not numeric",     "error", len(not_num)),
    ]
    if save:
        show(results, gate)
        save_results(log_conn, run_id, fname, results)
    if missing or not_num:
        raise DataQualityError(f"{gate}: {fname} schema missing={missing} not_numeric={not_num}")
    stop_on_errors(results, gate)
    return df[required]                                           # raw values, raw names


def extract(log_conn, run_id, paths, save=True):
    log.info("EXTRACT + GATE 1")
    return {name: gate1_raw(log_conn, run_id, name, path, save) for name, path in paths.items()}


# =====================================================================
# TRANSFORM — fix what can be fixed. Never raises: Gate 2 catches the rest.
# =====================================================================
def strip_text(df, cols):
    for c in cols:
        df[c] = df[c].astype("string").str.strip()
    return df


def to_ts(s):
    return pd.to_datetime(s, format=DATE_FORMAT, errors="coerce")  # bad date -> NaT


def transform_orders(raw):
    df = raw.rename(columns={
        "order_purchase_timestamp": "purchase_ts",
        "order_approved_at": "approved_ts",
        "order_delivered_carrier_date": "delivered_carrier_ts",
        "order_delivered_customer_date": "delivered_customer_ts",
        "order_estimated_delivery_date": "estimated_delivery_ts",
    })
    df = strip_text(df, ["order_id", "customer_id", "order_status"])
    df["order_status"] = df["order_status"].str.lower()
    for c in ["purchase_ts", "approved_ts", "delivered_carrier_ts",
              "delivered_customer_ts", "estimated_delivery_ts"]:
        df[c] = to_ts(df[c])
    df["delivery_days"] = (df["delivered_customer_ts"] - df["purchase_ts"]).dt.days.astype("Int64")
    is_late = (df["delivered_customer_ts"] > df["estimated_delivery_ts"]).astype("boolean")
    is_late[df["delivered_customer_ts"].isna()] = pd.NA            # not delivered = unknown
    df["is_late"] = is_late
    return df


def transform_items(raw):
    df = raw.rename(columns={"shipping_limit_date": "shipping_limit_ts"})
    df = strip_text(df, ["order_id", "product_id", "seller_id"])
    df["shipping_limit_ts"] = to_ts(df["shipping_limit_ts"])
    df["total_amount"] = df["price"] + df["freight_value"]
    return df


def transform_payments(raw):
    df = strip_text(raw, ["order_id", "payment_type"])
    df["payment_type"] = df["payment_type"].str.lower()
    return df


def transform_reviews(raw):
    df = raw.rename(columns={"review_creation_date": "review_creation_ts",
                             "review_answer_timestamp": "review_answer_ts"})
    df = strip_text(df, ["review_id", "order_id"])
    df["review_creation_ts"] = to_ts(df["review_creation_ts"])
    df["review_answer_ts"] = to_ts(df["review_answer_ts"])
    df["has_comment"] = (
        df["review_comment_title"].notna() | df["review_comment_message"].notna()
    )
    df["answer_hours"] = (
        (df["review_answer_ts"] - df["review_creation_ts"]).dt.total_seconds() / 3600
    ).round(2)
    return df


def transform_customers(raw):
    df = raw.rename(columns={"customer_zip_code_prefix": "zip_code_prefix",
                             "customer_city": "city", "customer_state": "state"})
    df["zip_code_prefix"] = df["zip_code_prefix"].astype("string").str.zfill(5)
    return strip_text(df, ["customer_id", "customer_unique_id", "city", "state"])


def transform_sellers(raw):
    df = raw.rename(columns={"seller_zip_code_prefix": "zip_code_prefix",
                             "seller_city": "city", "seller_state": "state"})
    df["zip_code_prefix"] = df["zip_code_prefix"].astype("string").str.zfill(5)
    return strip_text(df, ["seller_id", "city", "state"])


def transform_products(raw, categories):
    df = raw.rename(columns={"product_category_name": "category_pt",
                             "product_weight_g": "weight_g",
                             "product_length_cm": "length_cm",
                             "product_height_cm": "height_cm",
                             "product_width_cm": "width_cm",
                             "product_photos_qty": "photos_qty"})
    df = strip_text(df, ["product_id", "category_pt"])
    cat = categories.rename(columns={"product_category_name": "category_pt",
                                     "product_category_name_english": "category_en"})
    df = df.merge(strip_text(cat, ["category_pt", "category_en"]), on="category_pt", how="left")
    for c in ["weight_g", "length_cm", "height_cm", "width_cm", "photos_qty"]:
        df[c] = pd.to_numeric(df[c], errors="coerce").round().astype("Int64")
    return df


# =====================================================================
# INCREMENT — only orders purchased after the watermark
# =====================================================================
def read_watermark(cur, lock=False):
    cur.execute("SELECT last_loaded_ts FROM staging.etl_control WHERE table_name = %s"
                + (" FOR UPDATE" if lock else ""), (CONTROL_KEY,))
    row = cur.fetchone()
    return row[0] if row else None                     # first run: None -> load everything


def new_rows(tables, wm_from):
    """Orders drive the watermark. Items/payments/reviews follow their order."""
    orders, items, payments, reviews = tables
    if wm_from is None:
        new_orders = orders
    else:
        new_orders = orders[orders["purchase_ts"] > pd.Timestamp(wm_from)]
    ids = new_orders["order_id"]
    new_items = items[items["order_id"].isin(ids)]
    new_payments = payments[payments["order_id"].isin(ids)]
    new_reviews = reviews[reviews["order_id"].isin(ids)]
    # a row whose order is not in the file at all: warn, it may arrive next run
    orphans = {
        "items":    int((~items["order_id"].isin(orders["order_id"])).sum()),
        "payments": int((~payments["order_id"].isin(orders["order_id"])).sum()),
        "reviews":  int((~reviews["order_id"].isin(orders["order_id"])).sum()),
    }
    return new_orders, new_items, new_payments, new_reviews, orphans


# =====================================================================
# GATE 2 · staging — are the ROWS good enough?
# =====================================================================
def apply_rules(df, rules):
    """rules = [(name, mask), ...] -> is_bad, reason, one warn CheckResult per rule."""
    reason = pd.Series("", index=df.index)
    results = []
    for name, mask in rules:
        mask = mask.fillna(False).astype(bool)
        reason.loc[mask] += name + ";"
        results.append(CheckResult(name, "warn", int(mask.sum())))
    return reason != "", reason, results


def gate2_staging(log_conn, run_id, raw, batch, dims, orphans):
    gate = "GATE 2 · staging"
    customers, products, sellers = dims
    orders, items, payments, reviews = batch

    # ---- dimension sources: the natural key must be clean --------
    check(log_conn, run_id, gate, "dimension files", [
        CheckResult("customers: unique(customer_id)", "error",
                    int(customers["customer_id"].duplicated(keep=False).sum())),
        CheckResult("products: unique(product_id)", "error",
                    int(products["product_id"].duplicated(keep=False).sum())),
        CheckResult("sellers: unique(seller_id)", "error",
                    int(sellers["seller_id"].duplicated(keep=False).sum())),
    ])

    # ---- orders ----------------------------------------------------
    keys = [
        CheckResult("orders: not_null(order_id)", "error", int(orders["order_id"].isna().sum())),
        CheckResult("orders: unique(order_id)", "error",
                    int(orders["order_id"].duplicated(keep=False).sum())),
    ]
    o_raw = raw["orders"].loc[orders.index]
    o_bad, o_reason, o_rules = apply_rules(orders, [
        ("missing customer_id",      orders["customer_id"].isna()),
        ("unknown customer_id",      ~orders["customer_id"].isin(customers["customer_id"])),
        ("unknown order_status",     ~orders["order_status"].isin(VALID_STATUSES)),
        ("missing purchase date",    o_raw["order_purchase_timestamp"].isna()),
        ("invalid purchase date",    o_raw["order_purchase_timestamp"].notna()
                                     & orders["purchase_ts"].isna()),
        ("invalid approved date",    o_raw["order_approved_at"].notna()
                                     & orders["approved_ts"].isna()),
        ("approved before purchase", orders["approved_ts"] < orders["purchase_ts"]),
    ])
    check(log_conn, run_id, gate, "staging.orders", keys + o_rules)
    limit(gate, "orders", int(o_bad.sum()), len(orders))

    # the cascade: everything of a quarantined order is quarantined too
    quarantined_orders = set(orders.loc[o_bad, "order_id"])

    # ---- order_items -----------------------------------------------
    keys = [
        CheckResult("items: not_null(order_id)", "error", int(items["order_id"].isna().sum())),
        CheckResult("items: unique(order_id,order_item_id)", "error",
                    int(items.duplicated(subset=["order_id", "order_item_id"], keep=False).sum())),
        CheckResult("items without an order (in the file)", "warn", orphans["items"]),
    ]
    i_bad, i_reason, i_rules = apply_rules(items, [
        ("bad_price",          ~items["price"].between(*PRICE_RANGE)),
        ("bad_freight",        items["freight_value"] < 0),
        ("unknown product_id", ~items["product_id"].isin(products["product_id"])),
        ("unknown seller_id",  ~items["seller_id"].isin(sellers["seller_id"])),
        ("order quarantined",  items["order_id"].isin(quarantined_orders)),
    ])
    check(log_conn, run_id, gate, "staging.order_items", keys + i_rules)
    limit(gate, "items", int(i_bad.sum()), len(items))

    # ---- order_payments ---------------------------------------------
    keys = [
        CheckResult("payments: not_null(order_id)", "error",
                    int(payments["order_id"].isna().sum())),
        CheckResult("payments: unique(order_id,payment_sequential)", "error",
                    int(payments.duplicated(subset=["order_id", "payment_sequential"],
                                            keep=False).sum())),
        CheckResult("payments without an order (in the file)", "warn", orphans["payments"]),
    ]
    p_bad, p_reason, p_rules = apply_rules(payments, [
        ("bad_payment_value",    payments["payment_value"] < 0),
        ("bad_installments",     payments["payment_installments"] < 0),
        ("unknown payment_type", ~payments["payment_type"].isin(VALID_PAY_TYPES)),
        ("order quarantined",    payments["order_id"].isin(quarantined_orders)),
    ])
    check(log_conn, run_id, gate, "staging.order_payments", keys + p_rules)
    limit(gate, "payments", int(p_bad.sum()), len(payments))

    # ---- order_reviews ----------------------------------------------
    keys = [
        CheckResult("reviews: not_null(review_id)", "error",
                    int(reviews["review_id"].isna().sum())),
        CheckResult("reviews: not_null(order_id)", "error",
                    int(reviews["order_id"].isna().sum())),
        CheckResult("reviews: unique(review_id,order_id)", "error",
                    int(reviews.duplicated(subset=["review_id", "order_id"], keep=False).sum())),
        CheckResult("reviews without an order (in the file)", "warn", orphans["reviews"]),
    ]
    r_bad, r_reason, r_rules = apply_rules(reviews, [
        ("bad_review_score",     ~reviews["review_score"].between(*SCORE_RANGE)),
        ("invalid creation date", reviews["review_creation_ts"].isna()),
        ("answer before creation",
            reviews["review_answer_ts"].notna()
            & (reviews["review_answer_ts"] < reviews["review_creation_ts"])),
        ("order quarantined",    reviews["order_id"].isin(quarantined_orders)),
    ])
    check(log_conn, run_id, gate, "staging.order_reviews", keys + r_rules)
    limit(gate, "reviews", int(r_bad.sum()), len(reviews))

    # ---- keep the evidence, return the good rows --------------------
    for table, raw_df, bad, reason in [
        ("staging.orders_quarantine",         raw["orders"],   o_bad, o_reason),
        ("staging.order_items_quarantine",    raw["items"],    i_bad, i_reason),
        ("staging.order_payments_quarantine", raw["payments"], p_bad, p_reason),
        ("staging.order_reviews_quarantine",  raw["reviews"],  r_bad, r_reason),
    ]:
        save_quarantine(log_conn, run_id, table,
                        raw_df.loc[bad[bad].index].assign(dq_reason=reason[bad]))

    good = [orders[~o_bad], items[~i_bad], payments[~p_bad], reviews[~r_bad]]
    n_bad = int(o_bad.sum()) + int(i_bad.sum()) + int(p_bad.sum()) + int(r_bad.sum())
    log.info(f"  quarantined: {int(o_bad.sum()):,} orders, {int(i_bad.sum()):,} items, "
             f"{int(p_bad.sum()):,} payments, {int(r_bad.sum()):,} reviews")
    return good, n_bad


# =====================================================================
# LOAD — staging (replace this batch's rows)
# =====================================================================
STG_ORDER_COLS = ["order_id", "customer_id", "order_status", "purchase_ts", "approved_ts",
                  "delivered_carrier_ts", "delivered_customer_ts", "estimated_delivery_ts",
                  "delivery_days", "is_late"]
STG_ITEM_COLS = ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_ts",
                 "price", "freight_value", "total_amount"]
STG_PAYMENT_COLS = ["order_id", "payment_sequential", "payment_type",
                    "payment_installments", "payment_value"]
STG_REVIEW_COLS = ["review_id", "order_id", "review_score", "has_comment",
                   "review_creation_ts", "review_answer_ts", "answer_hours"]
STG_CUSTOMER_COLS = ["customer_id", "customer_unique_id", "zip_code_prefix", "city", "state"]
STG_PRODUCT_COLS = ["product_id", "category_pt", "category_en", "weight_g",
                    "length_cm", "height_cm", "width_cm", "product_photos_qty"]
DIM_PRODUCT_COLS = ["product_id", "category_pt", "category_en", "weight_g", "photos_qty"]
STG_SELLER_COLS = ["seller_id", "zip_code_prefix", "city", "state"]


def load_staging(cur, good):
    """Delete this batch's orders and their rows, insert them again: re-run safe."""
    orders, items, payments, reviews = good
    ids = list(orders["order_id"])
    for table in ["order_items", "order_payments", "order_reviews"]:
        cur.execute(f"DELETE FROM staging.{table} WHERE order_id = ANY(%s)", (ids,))
    cur.execute("DELETE FROM staging.orders WHERE order_id = ANY(%s)", (ids,))
    cur.execute("DELETE FROM staging.order_reviews WHERE review_id = ANY(%s)",
                (list(reviews["review_id"]),))
    insert_df(cur, "staging.orders", orders[STG_ORDER_COLS])
    insert_df(cur, "staging.order_items", items[STG_ITEM_COLS])
    insert_df(cur, "staging.order_payments", payments[STG_PAYMENT_COLS])
    insert_df(cur, "staging.order_reviews", reviews[STG_REVIEW_COLS])


def load_staging_dims(cur, dims, good):
    """The dimension rows this batch needs -> staging (delete + insert, re-run safe)."""
    customers, products, sellers = dims
    orders, items, _, _ = good
    products = products.rename(columns={"photos_qty": "product_photos_qty"})
    batches = [
        ("staging.customers", "customer_id",
         customers[customers["customer_id"].isin(orders["customer_id"])][STG_CUSTOMER_COLS]),
        ("staging.products", "product_id",
         products[products["product_id"].isin(items["product_id"])][STG_PRODUCT_COLS]),
        ("staging.sellers", "seller_id",
         sellers[sellers["seller_id"].isin(items["seller_id"])][STG_SELLER_COLS]),
    ]
    for table, key, df in batches:
        cur.execute(f"DELETE FROM {table} WHERE {key} = ANY(%s)", (list(df[key]),))
        n = insert_df(cur, table, df)
        log.info(f"  {table}: {n:,} rows")


# =====================================================================
# READ — steps 3-5 read this batch back from staging
# =====================================================================
ORDER_TS_COLS = ["purchase_ts", "approved_ts", "delivered_carrier_ts",
                 "delivered_customer_ts", "estimated_delivery_ts"]


def read_plan(log_conn, run_id):
    """What step 2 planned for this run: (rows_read, watermark_from, watermark_to)."""
    with log_conn.cursor() as cur:
        cur.execute("""
            SELECT rows_read, watermark_from, watermark_to FROM staging.etl_log
            WHERE run_id = %s AND step_name = %s AND status = 'SUCCESS'
            ORDER BY finished_at DESC LIMIT 1""", (run_id, f"{STEP_NAME}.staging"))
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(
            f"no successful 'staging' step for run {run_id}: run --step staging first")
    return row


def read_staging(cur, wm_from, wm_to):
    """This batch from staging -> the same DataFrames step 2 had in memory."""
    orders = read_sql(cur, f"""
        SELECT {", ".join(STG_ORDER_COLS)} FROM staging.orders
        WHERE purchase_ts > COALESCE(%s, '-infinity'::timestamp) AND purchase_ts <= %s""",
        (wm_from, wm_to))
    ids = list(orders["order_id"])
    items = read_sql(cur, f"""
        SELECT {", ".join(STG_ITEM_COLS)} FROM staging.order_items
        WHERE order_id = ANY(%s)""", (ids,))
    payments = read_sql(cur, f"""
        SELECT {", ".join(STG_PAYMENT_COLS)} FROM staging.order_payments
        WHERE order_id = ANY(%s)""", (ids,))
    reviews = read_sql(cur, f"""
        SELECT {", ".join(STG_REVIEW_COLS)} FROM staging.order_reviews
        WHERE order_id = ANY(%s)""", (ids,))
    customers = read_sql(cur, f"""
        SELECT {", ".join(STG_CUSTOMER_COLS)} FROM staging.customers
        WHERE customer_id = ANY(%s)""", (list(orders["customer_id"].unique()),))
    products = read_sql(cur, """
        SELECT product_id, category_pt, category_en, weight_g,
               product_photos_qty AS photos_qty
        FROM staging.products
        WHERE product_id = ANY(%s)""", (list(items["product_id"].unique()),))
    sellers = read_sql(cur, f"""
        SELECT {", ".join(STG_SELLER_COLS)} FROM staging.sellers
        WHERE seller_id = ANY(%s)""", (list(items["seller_id"].unique()),))

    # Postgres -> pandas types (NUMERIC comes back as Decimal, NULL int as object)
    for c in ORDER_TS_COLS:
        orders[c] = pd.to_datetime(orders[c])
    items["shipping_limit_ts"] = pd.to_datetime(items["shipping_limit_ts"])
    for c in ["price", "freight_value", "total_amount"]:
        items[c] = pd.to_numeric(items[c]).astype("float64")
    payments["payment_value"] = pd.to_numeric(payments["payment_value"]).astype("float64")
    reviews["review_creation_ts"] = pd.to_datetime(reviews["review_creation_ts"])
    reviews["review_answer_ts"] = pd.to_datetime(reviews["review_answer_ts"])
    reviews["answer_hours"] = pd.to_numeric(reviews["answer_hours"])
    for c in ["weight_g", "photos_qty"]:
        products[c] = pd.to_numeric(products[c]).astype("Int64")
    return orders, items, payments, reviews, (customers, products, sellers)


# =====================================================================
# LOAD — dimensions: ids we have not seen yet get a new surrogate key
# =====================================================================
def key_has_default(cur, table, key):
    """True if Postgres fills the key itself (SERIAL / IDENTITY)."""
    schema, name = table.split(".")
    cur.execute("""SELECT column_default IS NOT NULL OR is_identity = 'YES'
                   FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s AND column_name = %s""",
                (schema, name, key))
    return bool(cur.fetchone()[0])


def upsert_dim(cur, table, key, natural_key, source):
    """Insert the source rows whose natural key is not in the dim yet. Returns how many."""
    existing = read_sql(cur, f"SELECT {natural_key}, {key} FROM {table}")
    new = source[~source[natural_key].isin(existing[natural_key])]
    if not new.empty:
        if key_has_default(cur, table, key):
            insert_df(cur, table, new)                           # Postgres gives the key
        else:
            start = max(int(existing[key].max()) if len(existing) else 0, 0) + 1
            insert_df(cur, table, new.assign(**{key: range(start, start + len(new))}))
    log.info(f"  {table}: {len(new):,} new rows")
    return len(new)


# name -> (table, surrogate key, natural key, staging columns), IDENTITY-keyed dims
DIMS = {
    "customer": ("dw.dim_customer", "customer_key", "customer_id", STG_CUSTOMER_COLS),
    "product":  ("dw.dim_product", "product_key", "product_id", DIM_PRODUCT_COLS),
    "seller":   ("dw.dim_seller", "seller_key", "seller_id", STG_SELLER_COLS),
}

# lookups the fact steps need: natural key -> surrogate key
LOOKUPS = {
    **{name: (table, key, natural) for name, (table, key, natural, _) in DIMS.items()},
    "payment_type": ("dw.dim_payment_type", "payment_type_key", "payment_type"),
}


def read_lookups(cur):
    """The fact steps: natural key -> surrogate key, from the dims loaded in step 3."""
    lookups = {name: read_sql(cur, f"SELECT {natural}, {key} FROM {table}")
               for name, (table, key, natural) in LOOKUPS.items()}
    lookups["date"] = read_sql(cur, "SELECT full_date, date_key FROM dw.dim_date")
    return lookups


def dim_date_rows(start, end):
    """One dim_date row per day in [start, end] (plus the -1 unknown member elsewhere)."""
    day = pd.Series(pd.date_range(start, end))
    return pd.DataFrame({
        "date_key": day.dt.strftime("%Y%m%d").astype(int),
        "full_date": day.dt.date,
        "year": day.dt.year,
        "quarter": day.dt.quarter,
        "month": day.dt.month,
        "month_name": day.dt.month_name(),
        "day_name": day.dt.day_name(),
        "is_weekend": day.dt.dayofweek >= 5,
    })


# =====================================================================
# TRANSFORM — the fact tables, built with pandas merge
# =====================================================================
def date_key(fact, lookup, ts_col, out_col):
    d = lookup.assign(full_date=pd.to_datetime(lookup["full_date"]))
    day = fact[ts_col].dt.normalize().rename("full_date")
    keys = day.to_frame().merge(d, on="full_date", how="left")["date_key"]
    fact[out_col] = keys.fillna(UNKNOWN_KEY).astype(int).values
    return fact


FACT_COLS_ITEMS = ["order_id", "order_item_id", "customer_key", "product_key", "seller_key",
                   "purchase_date_key", "delivered_date_key", "estimated_date_key",
                   "order_status", "price", "freight_value"]
FACT_COLS_PAYMENTS = ["order_id", "payment_sequential", "customer_key", "payment_type_key",
                      "purchase_date_key", "payment_installments", "payment_value"]
FACT_COLS_REVIEWS = ["review_id", "order_id", "customer_key", "review_date_key",
                     "review_score", "has_comment", "answer_hours"]


def build_fact_items(batch, lookups):
    orders, items, _, _ = batch
    fact = items.merge(orders, on="order_id", how="inner", suffixes=("", "_order"))
    for dim in ["customer", "product", "seller"]:
        fact = fact.merge(lookups[dim], on=f"{dim}_id", how="left")
        fact[f"{dim}_key"] = fact[f"{dim}_key"].fillna(UNKNOWN_KEY).astype(int)
    fact = date_key(fact, lookups["date"], "purchase_ts", "purchase_date_key")
    fact = date_key(fact, lookups["date"], "delivered_customer_ts", "delivered_date_key")
    fact = date_key(fact, lookups["date"], "estimated_delivery_ts", "estimated_date_key")
    return fact[FACT_COLS_ITEMS]


def build_fact_payments(batch, lookups):
    orders, _, payments, _ = batch
    # payments carry no customer_id: join the order to get it
    fact = payments.merge(orders[["order_id", "customer_id", "purchase_ts"]],
                          on="order_id", how="inner")
    fact = fact.merge(lookups["customer"], on="customer_id", how="left")
    fact = fact.merge(lookups["payment_type"], on="payment_type", how="left")
    for k in ["customer_key", "payment_type_key"]:
        fact[k] = fact[k].fillna(UNKNOWN_KEY).astype(int)
    fact = date_key(fact, lookups["date"], "purchase_ts", "purchase_date_key")
    return fact[FACT_COLS_PAYMENTS]


def build_fact_reviews(batch, lookups):
    orders, _, _, reviews = batch
    # reviews carry no customer_id either: join the order to get it
    fact = reviews.merge(orders[["order_id", "customer_id"]], on="order_id", how="inner")
    fact = fact.merge(lookups["customer"], on="customer_id", how="left")
    fact["customer_key"] = fact["customer_key"].fillna(UNKNOWN_KEY).astype(int)
    fact = date_key(fact, lookups["date"], "review_creation_ts", "review_date_key")
    return fact[FACT_COLS_REVIEWS]


# =====================================================================
# GATE 3 · dw — is each FACT right? (before and after the insert, before commit)
# =====================================================================
def gate3_dw(log_conn, run_id, name, fact, staged, spec):
    """Before the insert: is the fact DataFrame right?"""
    no_unknown = [
        CheckResult(f"{k} = -1", "error", int((fact[k] == UNKNOWN_KEY).sum()))
        for k in spec["no_unknown"]
    ]
    check(log_conn, run_id, "GATE 3 · dw", f"dw.fact_{name}", [
        CheckResult("row count: fact = staging rows", "error",
                    abs(len(fact) - len(staged))),
        CheckResult(f"SUM({spec['measure']}): fact = staging", "error",
                    0 if round(fact[spec["measure"]].sum(), 2)
                        == round(staged[spec["measure"]].sum(), 2) else 1),
        *no_unknown,
    ])


def gate3_reconcile(log_conn, run_id, name, fact, already, inserted):
    """After the insert, before commit: did Postgres insert what we expected?"""
    check(log_conn, run_id, "GATE 3 · dw", f"dw.fact_{name}", [
        CheckResult("inserted = fact rows - already in dw", "error",
                    abs(inserted - (len(fact) - already))),
    ])


def load_fact_table(cur, name, fact, grain):
    """Insert new fact rows; rows already in dw are skipped (re-run safe)."""
    existing = read_sql(cur, f"""SELECT {", ".join(grain)} FROM dw.fact_{name}
                                 WHERE order_id = ANY(%s)""",
                        (list(fact["order_id"].unique()),))
    already = len(fact.merge(existing, on=grain))
    inserted = insert_df(cur, f"dw.fact_{name}", fact,
                         f"ON CONFLICT ({', '.join(grain)}) DO NOTHING")
    return already, inserted


def update_watermark(cur, wm_to):
    cur.execute("UPDATE staging.etl_control SET last_loaded_ts = %s WHERE table_name = %s",
                (wm_to, CONTROL_KEY))
    if cur.rowcount == 0:                                          # first run
        cur.execute("INSERT INTO staging.etl_control (table_name, last_loaded_ts) "
                    "VALUES (%s, %s)", (CONTROL_KEY, wm_to))


# =====================================================================
# Facts: which staged table feeds it, grain, measure, keys that may not be -1
# =====================================================================
FACT_SPECS = {
    "order_items": {
        "staged": 1, "build": build_fact_items,
        "grain": ["order_id", "order_item_id"], "measure": "price",
        "no_unknown": ["customer_key", "product_key", "seller_key", "purchase_date_key"],
    },
    "payments": {
        "staged": 2, "build": build_fact_payments,
        "grain": ["order_id", "payment_sequential"], "measure": "payment_value",
        "no_unknown": ["customer_key", "payment_type_key", "purchase_date_key"],
    },
    "reviews": {
        "staged": 3, "build": build_fact_reviews,
        "grain": ["review_id", "order_id"], "measure": "review_score",
        "no_unknown": ["customer_key", "review_date_key"],
    },
}


# =====================================================================
# STEP 1 · gate1 — files only
# =====================================================================
def step_gate1(log_conn, conn, run_id, paths, s):
    raw = extract(log_conn, run_id, paths)
    s["rows_read"] = sum(len(df) for df in raw.values())
    s["message"] = "files ok: " + ", ".join(f"{n}={len(df):,}" for n, df in raw.items())


# =====================================================================
# STEP 2 · staging — CSV -> transform -> Gate 2 -> staging   (ONE transaction)
# =====================================================================
def step_staging(log_conn, conn, run_id, paths, s):
    with log_conn.cursor() as cur:
        wm_from = read_watermark(cur)
    s["wm_from"] = s["wm_to"] = wm_from

    raw = extract(log_conn, run_id, paths, save=False)           # Gate 1 already logged

    log.info("TRANSFORM")
    orders = transform_orders(raw["orders"])
    items = transform_items(raw["items"])
    payments = transform_payments(raw["payments"])
    reviews = transform_reviews(raw["reviews"])
    dims = (transform_customers(raw["customers"]),
            transform_products(raw["products"], raw["categories"]),
            transform_sellers(raw["sellers"]))

    new_orders, new_items, new_pay, new_rev, orphans = new_rows(
        (orders, items, payments, reviews), wm_from)
    s["rows_read"] = len(new_orders) + len(new_items) + len(new_pay) + len(new_rev)
    log.info(f"INCREMENT: watermark {wm_from} -> {len(new_orders):,} new orders, "
             f"{len(new_items):,} items, {len(new_pay):,} payments, {len(new_rev):,} reviews")
    if new_orders.empty:
        s["message"] = "nothing new after the watermark"
        return                                                    # later steps see rows_read = 0

    # the plan: from ALL new orders, before quarantine, so bad orders are not read again
    wm_to = new_orders["purchase_ts"].max().to_pydatetime()

    log.info("GATE 2")
    good, n_bad = gate2_staging(
        log_conn, run_id, raw,
        (new_orders, new_items, new_pay, new_rev), dims, orphans)

    log.info("LOAD staging")
    with conn:
        with conn.cursor() as cur:
            load_staging(cur, good)
            load_staging_dims(cur, dims, good)
    # leaving the block = COMMIT

    s.update(wm_to=wm_to, rows_loaded=sum(len(g) for g in good), rows_rejected=n_bad,
             message=f"staged orders={len(good[0])} items={len(good[1])} "
                     f"payments={len(good[2])} reviews={len(good[3])} "
                     f"quarantined={n_bad} · plan watermark {wm_from} -> {wm_to}")


# =====================================================================
# STEP 3 · dim_<name> — staging -> one dimension   (ONE transaction each)
# =====================================================================
def step_dim(name, log_conn, conn, run_id, paths, s):
    planned_rows, wm_from, wm_to = read_plan(log_conn, run_id)
    s["wm_from"] = s["wm_to"] = wm_from                           # only finalize moves it
    if planned_rows == 0:
        s["message"] = "nothing new after the watermark"
        return

    table, key, natural_key, cols = DIMS[name]
    log.info(f"READ staging + LOAD {table}")
    with conn:
        with conn.cursor() as cur:
            _, _, _, _, dims = read_staging(cur, wm_from, wm_to)
            source = dict(zip(DIMS, dims))[name][cols]
            inserted = upsert_dim(cur, table, key, natural_key, source)
    # leaving the block = COMMIT

    s.update(rows_read=len(source), rows_loaded=inserted,
             message=f"{table}: inserted={inserted} already_in_dw={len(source) - inserted}")


def step_dim_payment_type(log_conn, conn, run_id, paths, s):
    """Payment types are pipeline-keyed: distinct types in this batch get keys max+1..."""
    planned_rows, wm_from, wm_to = read_plan(log_conn, run_id)
    s["wm_from"] = s["wm_to"] = wm_from
    if planned_rows == 0:
        s["message"] = "nothing new after the watermark"
        return

    with conn:
        with conn.cursor() as cur:
            source = read_sql(cur, """
                SELECT DISTINCT payment_type FROM staging.order_payments
                ORDER BY payment_type""")                        # sorted: stable keys
            source = source.dropna(subset=["payment_type"])
            inserted = upsert_dim(cur, "dw.dim_payment_type",
                                  "payment_type_key", "payment_type", source)

    s.update(rows_read=len(source), rows_loaded=inserted,
             message=f"dw.dim_payment_type: inserted={inserted} "
                     f"already_in_dw={len(source) - inserted}")


def step_dim_date(log_conn, conn, run_id, paths, s):
    """Extend dw.dim_date so every date the batch's facts need exists (+ the -1 member)."""
    planned_rows, wm_from, wm_to = read_plan(log_conn, run_id)
    s["wm_from"] = s["wm_to"] = wm_from
    if planned_rows == 0:
        s["message"] = "nothing new after the watermark"
        return

    with conn:
        with conn.cursor() as cur:
            orders, _, _, reviews, _ = read_staging(cur, wm_from, wm_to)
            used = pd.concat([
                orders[["purchase_ts", "delivered_customer_ts", "estimated_delivery_ts"]]
                    .stack().dropna(),
                reviews["review_creation_ts"].dropna(),
            ])
            if used.empty:
                s["message"] = "no dates in this batch"
                return
            frame = dim_date_rows(used.min().normalize(), used.max().normalize())
            n = insert_df(cur, "dw.dim_date", frame,
                          "ON CONFLICT (date_key) DO NOTHING")
            # the "no date yet" member exists exactly once (full attrs, key -1)
            unknown = dim_date_rows("1900-01-01", "1900-01-01")
            unknown["date_key"] = UNKNOWN_KEY
            insert_df(cur, "dw.dim_date", unknown,
                      "ON CONFLICT (date_key) DO NOTHING")

    s.update(rows_read=len(frame), rows_loaded=n,
             message=f"dw.dim_date: inserted={n} of {len(frame)} days "
                     f"({used.min().date()} -> {used.max().date()})")


# =====================================================================
# STEP 4 · fact_<name> — staging + dims -> fact -> Gate 3   (ONE transaction each)
# =====================================================================
def step_fact(name, log_conn, conn, run_id, paths, s):
    planned_rows, wm_from, wm_to = read_plan(log_conn, run_id)
    s["wm_from"] = s["wm_to"] = wm_from                           # only finalize moves it
    if planned_rows == 0:
        s["message"] = "nothing new after the watermark"
        return

    spec = FACT_SPECS[name]
    log.info(f"READ staging + LOAD dw.fact_{name} + GATE 3")
    with conn:
        with conn.cursor() as cur:
            orders, items, payments, reviews, _ = read_staging(cur, wm_from, wm_to)
            staged = [orders, items, payments, reviews][spec["staged"]]
            s["rows_read"] = len(staged)
            if staged.empty:                                     # e.g. all quarantined
                s["message"] = f"staging.{name} empty for this batch"
                return

            lookups = read_lookups(cur)
            fact = spec["build"]((orders, items, payments, reviews), lookups)
            gate3_dw(log_conn, run_id, name, fact, staged, spec)        # raise -> rollback
            already, inserted = load_fact_table(cur, name, fact, spec["grain"])
            gate3_reconcile(log_conn, run_id, name, fact, already, inserted)
    # leaving the block = COMMIT

    s.update(rows_loaded=inserted,
             message=f"fact_inserted={inserted} already_in_dw={already}")


# =====================================================================
# STEP 5 · finalize — all 3 facts green for this run -> move the watermark
# =====================================================================
def step_finalize(log_conn, conn, run_id, paths, s):
    planned_rows, wm_from, wm_to = read_plan(log_conn, run_id)
    s["wm_from"] = s["wm_to"] = wm_from
    if planned_rows == 0:
        s["message"] = "nothing new after the watermark"
        return

    with conn:
        with conn.cursor() as cur:
            current = read_watermark(cur, lock=True)
            if current == wm_to:                                  # this run is already in dw
                s.update(wm_from=wm_to, wm_to=wm_to,
                         message=f"already loaded up to {wm_to}")
                return
            if current != wm_from:                                # another run moved it
                raise RuntimeError(f"watermark is {current}, step 'staging' planned from "
                                   f"{wm_from}: re-run the whole DAG")

            # every fact step of this run must have succeeded at least once
            cur.execute("""
                SELECT DISTINCT ON (step_name) step_name, status FROM staging.etl_log
                WHERE run_id = %s AND step_name = ANY(%s)
                ORDER BY step_name, finished_at DESC""",
                (run_id, [f"{STEP_NAME}.{f}" for f in FACT_STEPS]))
            facts = dict(cur.fetchall())
            missing = [f for f in FACT_STEPS if facts.get(f"{STEP_NAME}.{f}") != "SUCCESS"]
            if missing:
                raise RuntimeError(f"cannot finalize: fact steps not green: {missing}")

            update_watermark(cur, wm_to)
    # leaving the block = COMMIT

    s.update(wm_to=wm_to, message=f"watermark {wm_from} -> {wm_to}")


# =====================================================================
# main — one step = one Airflow task
# =====================================================================
STEP_FUNCS = {
    "gate1": step_gate1,
    "staging": step_staging,
    **{f"dim_{name}": partial(step_dim, name) for name in DIMS},
    "dim_payment_type": step_dim_payment_type,
    "dim_date": step_dim_date,
    **{f"fact_{name}": partial(step_fact, name) for name in FACT_SPECS},
    "finalize": step_finalize,
}


def to_run_id(text):
    """Airflow's run_id (scheduled__2026-12-14T00:00:00+00:00) is not a UUID.
    Turn any text into the same UUID every time, so all tasks share one run_id."""
    if not text:
        return str(uuid.uuid4())
    try:
        return str(uuid.UUID(text))
    except ValueError:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"olist-capstone/{text}"))


def run_step(step, run_id, paths):
    started = datetime.now()
    s = dict(rows_read=0, rows_loaded=0, rows_rejected=0, wm_from=None, wm_to=None, message=None)
    log.info(f"===== {step} started (run {run_id[:8]}…) =====")

    log_conn = get_conn()
    log_conn.autocommit = True                                    # evidence commits at once
    conn = get_conn()
    try:
        with log_conn.cursor() as cur:
            cur.execute(SETUP_SQL)
        STEP_FUNCS[step](log_conn, conn, run_id, paths, s)
        log_run(log_conn, run_id, step, started, "SUCCESS", s)
        log.info(f"===== {step} SUCCESS: {s['message']} =====")

    except Exception as e:
        kind = "bad data" if isinstance(e, DataQualityError) else "pipeline bug"
        log_run(log_conn, run_id, step, started, "FAILED",
                {**s, "rows_loaded": 0, "rows_rejected": 0, "wm_to": s["wm_from"],
                 "message": f"{kind}: {e}"})
        log.error(f"FAILED {step} ({kind}): {e}")
        log.error("  this step rolled back · watermark not moved · dq_results and quarantine kept")
        if kind == "pipeline bug":
            log.exception("traceback")
        sys.exit(1)                                               # Airflow: red
    finally:
        conn.close()
        log_conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Capstone ETL: CSV -> staging -> star schema")
    ap.add_argument("--step", choices=STEPS + ("all",), default="all")
    ap.add_argument("--run-id", default=None, help="same value for all steps of one run")
    for name, path in FILES.items():
        ap.add_argument(f"--{name}", default=path)
    a = vars(ap.parse_args())

    rid = to_run_id(a["run_id"])
    paths = {name: a[name] for name in FILES}
    for step in (STEPS if a["step"] == "all" else (a["step"],)):
        run_step(step, rid, paths)
