"""
Python live coding exam - Olist order_items                         (about 40 minutes)

Q1  Drop null values                       5 min
Q2  Find and remove duplicates             5 min
Q3  Find suspicious items (for + if/else)  5 min
Q4  Build the rejected rows                5 min
Q5  Create two tables and load             8 min

Fill in every TODO, including the calls after each function and main().
The DB connection and the data are given. Read the question sheet for each step.
Run from the project root:  python scripts/exam.py
"""
import os
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ---------- DB connection (from .env) - given ----------
BASE_DIR = Path(__file__).resolve().parent.parent   # scripts/ -> project root
load_dotenv(BASE_DIR / ".env")

DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_URL = (f"postgresql+psycopg2://{DB_USER}:{quote_plus(DB_PASSWORD or '')}"
          f"@{DB_HOST}:{DB_PORT}/{DB_NAME}")

engine = create_engine(DB_URL)

# ---------- Raw data - given ----------
items = pd.DataFrame({
    "order_id":      ["o1", "o1", "o2", "o3", "o4", "o5", "o5", "o6", "o7", "o8"],
    "order_item_id": [1,    2,    1,    1,    1,    1,    1,    1,    1,    1],
    "seller_id":     ["s1", "s1", "s2", "s2", "s2", "s3", "s3", None, "s3", "s1"],
    "price":         [12.34, 12.34, 1000.00, 25.00, 40.00, 59.94, 59.94, 80.00, None, 7.77],
    "freight_value": [5.00,  5.00,  20.00,   30.00, 40.00, 15.10, 15.10, 10.00, 12.00, 8.00],
})


# =====================================================================
# Q1. Drop null values (5 min)
# =====================================================================
def drop_nulls(df):
    # remove rows where seller_id OR price is null
    clean = df.dropna(subset=["seller_id", "price"]).copy()
    dropped = len(df) - len(clean)
    # print the cleaned table
    print(clean)
    # return (cleaned DataFrame, number of rows dropped)
    return clean, dropped


# call drop_nulls with items -> store the results as clean_df and dropped
clean_df, dropped = drop_nulls(items)
# print how many rows were dropped
print(f"Dropped rows: {dropped}")


# =====================================================================
# Q2. Find and remove duplicates (5 min)
# An item is identified by order_id + order_item_id TOGETHER.
# =====================================================================
def handle_duplicates(df):
    key = ["order_id", "order_item_id"]
    # print "Duplicate rows:" and every copy of each duplicate
    print("Duplicate rows:")
    print(df[df.duplicated(subset=key, keep=False)])
    # remove duplicates, keep the FIRST row
    deduped = df.drop_duplicates(subset=key, keep="first").copy()
    removed = len(df) - len(deduped)
    # print the cleaned table
    print(deduped)
    # return (cleaned DataFrame, number of rows removed)
    return deduped, removed


# call handle_duplicates with clean_df -> store the results as deduped and removed
deduped, removed = handle_duplicates(clean_df)
# print how many rows were removed
print(f"Removed rows: {removed}")


# =====================================================================
# Q3. Find suspicious items with a FOR loop and IF / ELIF / ELSE (5 min)
# Strict comparisons (>): a value exactly equal is NOT suspicious.
# =====================================================================
def count_suspicious(df):
    count = 0
    # loop through each row of df
    for row in df.itertuples():
        if row.freight_value > row.price:
            print(f"{row.order_id} item {row.order_item_id}: SUSPICIOUS - freight is higher than price")
            count += 1
        elif row.price > 1000:
            print(f"{row.order_id} item {row.order_item_id}: SUSPICIOUS - price is over 1000")
            count += 1
        else:
            print(f"{row.order_id} item {row.order_item_id}: ok")
    # return count
    return count


# call count_suspicious with deduped -> store the result as suspicious
suspicious = count_suspicious(deduped)
# print the number of suspicious items
print(f"Suspicious items: {suspicious}")


# =====================================================================
# Q4. Build the rejected rows (5 min)
# =====================================================================
def build_rejected(raw_df, no_null_df):
    key = ["order_id", "order_item_id"]
    # rows with missing seller_id           -> reject_reason "missing seller_id"
    g1 = raw_df[raw_df["seller_id"].isna()].copy()
    g1["reject_reason"] = "missing seller_id"
    # rows with seller_id but missing price -> reject_reason "missing price"
    g2 = raw_df[raw_df["seller_id"].notna() & raw_df["price"].isna()].copy()
    g2["reject_reason"] = "missing price"
    # extra copies of duplicates            -> reject_reason "duplicate"
    g3 = no_null_df[no_null_df.duplicated(subset=key, keep="first")].copy()
    g3["reject_reason"] = "duplicate"
    # combine the three into one DataFrame (new index 0, 1, 2 ...), print and return it
    rejected = pd.concat([g1, g2, g3], ignore_index=True)
    print(rejected)
    return rejected


# call build_rejected with items and clean_df -> store the result as rejected_df
rejected_df = build_rejected(items, clean_df)
# print the number of rejected rows, good rows (deduped) and the total (must be 10)
print(f"Rejected: {len(rejected_df)}  good: {len(deduped)}  total: {len(rejected_df) + len(deduped)}")


# =====================================================================
# Q5. Create two tables and load (8 min)
# The staging schema exists; these two tables do NOT exist yet.
#
# staging.order_items_clean
#   order_id TEXT not null, order_item_id INTEGER not null, seller_id TEXT not null,
#   price NUMERIC(10,2) not null, freight_value NUMERIC(10,2),
#   loaded_at TIMESTAMP not null default now(),  PRIMARY KEY (order_id, order_item_id)
#
# staging.order_items_rejected
#   order_id TEXT, order_item_id INTEGER, seller_id TEXT, price NUMERIC(10,2),
#   freight_value NUMERIC(10,2), reject_reason TEXT not null,
#   loaded_at TIMESTAMP not null default now()   (no primary key)
# =====================================================================
def load_items(good_df, rejected_df, engine):
    create_sql = """
    CREATE TABLE IF NOT EXISTS staging.order_items_clean (
        order_id      TEXT          NOT NULL,
        order_item_id INTEGER       NOT NULL,
        seller_id     TEXT          NOT NULL,
        price         NUMERIC(10,2) NOT NULL,
        freight_value NUMERIC(10,2),
        loaded_at     TIMESTAMP     NOT NULL DEFAULT now(),
        PRIMARY KEY (order_id, order_item_id)
    );

    CREATE TABLE IF NOT EXISTS staging.order_items_rejected (
        order_id      TEXT,
        order_item_id INTEGER,
        seller_id     TEXT,
        price         NUMERIC(10,2),
        freight_value NUMERIC(10,2),
        reject_reason TEXT          NOT NULL,
        loaded_at     TIMESTAMP     NOT NULL DEFAULT now()
    );
    """
    # with engine.begin() as conn:      (one transaction)
    with engine.begin() as conn:
        # 1. run create_sql
        conn.exec_driver_sql(create_sql)
        # 2. delete all rows from both tables
        conn.execute(text("DELETE FROM staging.order_items_clean"))
        conn.execute(text("DELETE FROM staging.order_items_rejected"))
        # 3. to_sql good_df -> staging.order_items_clean, rejected_df -> staging.order_items_rejected
        good_df.to_sql("order_items_clean", conn, schema="staging",
                       if_exists="append", index=False)
        rejected_df.to_sql("order_items_rejected", conn, schema="staging",
                           if_exists="append", index=False)
        # 4. count the rows in each table
        good_count = conn.execute(text("SELECT COUNT(*) FROM staging.order_items_clean")).scalar()
        rejected_count = conn.execute(text("SELECT COUNT(*) FROM staging.order_items_rejected")).scalar()
    # print "Loaded X good items and Y rejected items" and return (X, Y)
    print(f"Loaded {good_count} good items and {rejected_count} rejected items")
    return good_count, rejected_count


def main():
    # call load_items with deduped, rejected_df and engine
    load_items(deduped, rejected_df, engine)


if __name__ == "__main__":
    main()
