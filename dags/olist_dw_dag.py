"""
olist_dw_dag.py  -  olist_dw: raw -> staging -> dw (star schema), TaskFlow API

                 dim_customer   dim_product   dim_payment_type
                          \\      |          /
            fact_order_items   fact_payments   fact_reviews
                          /      |          \\
                  dim_seller   dim_date

Task1 extract -> Task2 transform -> Task3 [5 dims in parallel]
                                -> Task4 [3 facts in parallel] -> check_load
"""
from contextlib import closing
from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "olist_dw"  # Airflow UI > Admin > Connections

# False = only add new dimension rows, leave the existing ones exactly as they are
# True  = also overwrite existing rows with the values from raw (SCD type 1)
UPDATE_DIMS = False

# dw stores "no date yet" (e.g. not delivered) as this key, not as NULL
UNKNOWN_DATE_KEY = -1

RAW_COLS = {
    "customers": [
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state",
    ],
    "products": [
        "product_id", "product_category_name", "product_weight_g", "product_photos_qty",
    ],
    "category_translation": ["product_category_name", "product_category_name_english"],
    "sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ],
    "order_items": [
        "order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value",
    ],
    "order_payments": [
        "order_id", "payment_sequential", "payment_type",
        "payment_installments", "payment_value",
    ],
    "order_reviews": [
        "review_id", "order_id", "review_score",
        "review_comment_title", "review_comment_message",
        "review_creation_date", "review_answer_timestamp",
    ],
}

# id = business key, cols = staging column -> type (same column names as in dw)
DIMS = {
    "customer": {
        "id": "customer_id",
        "cols": {
            "customer_id": "TEXT", "customer_unique_id": "TEXT",
            "zip_code_prefix": "TEXT", "city": "TEXT", "state": "TEXT",
        },
    },
    "product": {
        "id": "product_id",
        "cols": {
            "product_id": "TEXT", "category_pt": "TEXT", "category_en": "TEXT",
            "weight_g": "INT", "photos_qty": "INT",
        },
    },
    "seller": {
        "id": "seller_id",
        "cols": {
            "seller_id": "TEXT", "zip_code_prefix": "TEXT", "city": "TEXT", "state": "TEXT",
        },
    },
    "payment_type": {  # key is assigned by the pipeline, not by the database
        "id": "payment_type",
        "cols": {"payment_type_key": "INT", "payment_type": "TEXT"},
    },
    "date": {  # date_key is calculated here: 2018-01-31 -> 20180131
        "id": "date_key",
        "cols": {
            "date_key": "INT", "full_date": "DATE", "year": "INT", "quarter": "INT",
            "month": "INT", "month_name": "TEXT", "day_name": "TEXT", "is_weekend": "BOOLEAN",
        },
    },
}

# these dims get their surrogate key from the database (IDENTITY);
# payment_type and date keys are assigned by the pipeline itself
IDENTITY_KEY_DIMS = {"customer", "product", "seller"}

# id = fact grain (primary key), cols = dw column list,
# lookups = dw.dim_<name> join column -> staging business id,
# date_keys = columns that may hold UNKNOWN_DATE_KEY
FACTS = {
    "order_items": {
        "id": ["order_id", "order_item_id"],
        "cols": [
            "order_id", "order_item_id", "customer_key", "product_key", "seller_key",
            "purchase_date_key", "delivered_date_key", "estimated_date_key",
            "order_status", "price", "freight_value",
        ],
        "lookups": {"customer": "customer_id", "product": "product_id", "seller": "seller_id"},
        "date_keys": ["purchase_date_key", "delivered_date_key", "estimated_date_key"],
        "measure": "price",
    },
    "payments": {
        "id": ["order_id", "payment_sequential"],
        "cols": [
            "order_id", "payment_sequential", "customer_key", "payment_type_key",
            "purchase_date_key", "payment_installments", "payment_value",
        ],
        "lookups": {"customer": "customer_id", "payment_type": "payment_type"},
        "date_keys": ["purchase_date_key"],
        "measure": "payment_value",
    },
    "reviews": {
        "id": ["review_id", "order_id"],
        "cols": [
            "review_id", "order_id", "customer_key", "review_date_key",
            "review_score", "has_comment", "answer_hours",
        ],
        "lookups": {"customer": "customer_id"},
        "date_keys": ["review_date_key"],
        "measure": "review_score",
    },
}


# ---------- helpers ----------
def read_df(sql, params=None):
    with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


def insert_rows(cur, insert_sql, rows, batch=1000):
    """Insert many rows per statement. Works with both psycopg2 and psycopg 3."""
    for start in range(0, len(rows), batch):
        part = rows[start:start + batch]
        one_row = "(" + ", ".join(["%s"] * len(part[0])) + ")"
        sql = insert_sql.replace("VALUES %s", "VALUES " + ", ".join([one_row] * len(part)))
        cur.execute(sql, [value for row in part for value in row])


def write_df(df, insert_sql, before_sql=None):
    """before_sql + insert run in ONE transaction (an error rolls back both)."""
    df = df.astype(object).where(df.notna(), None)  # NaN / NaT -> NULL
    rows = list(df.itertuples(index=False, name=None))
    with closing(PostgresHook(CONN_ID).get_conn()) as conn:
        with conn, conn.cursor() as cur:
            if before_sql:
                cur.execute(before_sql)
            insert_rows(cur, insert_sql, rows)
    return len(rows)


def write_staging(df, name, col_types):
    """Rebuild staging.airflow_<name>. These tables belong to this DAG only."""
    table = f"staging.airflow_{name}"
    ddl = ", ".join(f"{col} {typ}" for col, typ in col_types.items())
    return write_df(
        df[list(col_types)],
        f"INSERT INTO {table} ({', '.join(col_types)}) VALUES %s",
        before_sql=f"DROP TABLE IF EXISTS {table}; CREATE TABLE {table} ({ddl});",
    )


def upsert_dw(df, table, cols, id_cols):
    """Insert new rows, update existing ones. A NULL never replaces an existing value."""
    updates = ", ".join(
        f"{c} = COALESCE(EXCLUDED.{c}, t.{c})" for c in cols if c not in id_cols
    )
    return write_df(
        df[cols],
        f"INSERT INTO {table} AS t ({', '.join(cols)}) VALUES %s "
        f"ON CONFLICT ({', '.join(id_cols)}) DO UPDATE SET {updates}",
    )


def to_date_key(dates):
    """2018-01-31 -> 20180131, missing date -> NULL."""
    return pd.to_numeric(dates.dt.strftime("%Y%m%d")).astype("Int64")


# ---------- DAG ----------
@dag(
    dag_id="olist_dw_etl",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["olist", "etl", "star-schema"],
)
def olist_dw_etl():

    @task(retries=0)
    def check_tables():
        """Check raw, staging and dw before touching any data."""
        problems = []

        if read_df("SELECT 1 FROM pg_namespace WHERE nspname = 'staging'").empty:
            problems.append("schema staging not found")

        # 1) tables and columns
        needed = {f"raw.{name}": cols for name, cols in RAW_COLS.items()}
        for name, dim in DIMS.items():
            needed[f"dw.dim_{name}"] = list(dict.fromkeys([f"{name}_key", *dim["cols"]]))
        for name, fact in FACTS.items():
            needed[f"dw.fact_{name}"] = fact["cols"]

        for table, cols in needed.items():
            schema, name = table.split(".")
            found = read_df(
                """SELECT column_name, (column_default IS NOT NULL OR is_identity = 'YES') AS auto
                   FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s""",
                (schema, name),
            )
            names = found["column_name"].tolist()
            missing = [c for c in cols if c not in names]
            if not names:
                print(f"MISSING  {table}")
                problems.append(f"{table}: table not found")
            elif missing:
                print(f"BAD      {table}: missing {missing}")
                problems.append(f"{table}: missing {missing}, table has {names}")
            else:
                rows = read_df(f"SELECT count(*) AS n FROM {table}")["n"].iloc[0]
                print(f"OK       {table}: {rows} rows")

            # 2) the database must generate customer_key, product_key, seller_key
            dim_name = name.replace("dim_", "")
            if name.startswith("dim_") and dim_name in IDENTITY_KEY_DIMS:
                key = f"{dim_name}_key"
                if key in names and not found.set_index("column_name").loc[key, "auto"]:
                    problems.append(f"{table}: {key} is not SERIAL / IDENTITY")

        # 3) one row per business key / fact grain: needs a PRIMARY KEY / UNIQUE
        keys = [(f"dw.dim_{n}", [d["id"]]) for n, d in DIMS.items()]
        keys += [(f"dw.fact_{n}", f["id"]) for n, f in FACTS.items()]
        for table, cols in keys:
            indexes = read_df(
                """SELECT string_agg(a.attname, ',' ORDER BY a.attname) AS cols
                   FROM pg_index i
                   JOIN pg_attribute a
                     ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                   WHERE i.indrelid = to_regclass(%s)
                     AND i.indisunique AND i.indpred IS NULL
                   GROUP BY i.indexrelid""",
                (table,),
            )["cols"].tolist()
            if ",".join(sorted(cols)) not in indexes:
                problems.append(f"{table}: no PRIMARY KEY / UNIQUE on {cols}")

        if problems:
            raise ValueError("Table check failed -> " + " | ".join(problems))

    @task
    def extract():
        """Task1 - raw -> staging: copy as-is, everything as TEXT."""
        counts = {}
        for name, cols in RAW_COLS.items():
            df = read_df(f"SELECT {', '.join(c + '::text' for c in cols)} FROM raw.{name}")
            if df.empty:
                raise ValueError(f"raw.{name} is empty")
            counts[name] = write_staging(df, f"{name}_raw", {c: "TEXT" for c in cols})
        return counts

    @task
    def transform():
        """Task2 - staging -> staging: clean, and shape into 5 dims + 3 facts."""
        raw = {}
        for name in RAW_COLS:
            df = read_df(f"SELECT * FROM staging.airflow_{name}_raw")
            for col in df.columns:
                df[col] = df[col].str.strip()
            raw[name] = df.mask(df == "")  # empty text -> NULL
        dims, counts = {}, {}

        # --- dim_customer, dim_seller: shorter column names, same as in dw
        for name in ["customer", "seller"]:
            df = raw[f"{name}s"].rename(columns={
                f"{name}_zip_code_prefix": "zip_code_prefix",
                f"{name}_city": "city",
                f"{name}_state": "state",
            })
            df["state"] = df["state"].str.upper()
            dims[name] = df

        # --- dim_product: add the English category name
        names = raw["category_translation"].dropna().drop_duplicates("product_category_name")
        df = raw["products"].merge(names, on="product_category_name", how="left")
        df = df.rename(columns={
            "product_category_name": "category_pt",
            "product_category_name_english": "category_en",
            "product_weight_g": "weight_g",
            "product_photos_qty": "photos_qty",
        })
        df["category_pt"] = df["category_pt"].fillna("unknown")
        df["category_en"] = df["category_en"].fillna(df["category_pt"])  # no translation
        for col in ["weight_g", "photos_qty"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        dims["product"] = df

        # --- orders: clean once, shared by all three facts
        orders = raw["orders"]
        orders["order_status"] = orders["order_status"].str.lower()
        for new, old in [
            ("purchase_date", "order_purchase_timestamp"),
            ("delivered_date", "order_delivered_customer_date"),
            ("estimated_date", "order_estimated_delivery_date"),
        ]:
            orders[new] = pd.to_datetime(orders[old], errors="coerce").dt.normalize()
            orders[f"{new}_key"] = to_date_key(orders[new])
        orders = orders.dropna(subset=["order_id", "customer_id", "purchase_date"])
        orders = orders.drop_duplicates(subset="order_id", keep="last")

        # --- fact_order_items: order_items JOIN orders (one row per item)
        items = raw["order_items"]
        for col in ["order_item_id", "price", "freight_value"]:
            items[col] = pd.to_numeric(items[col], errors="coerce")
        items = items.dropna(subset=["order_id", "order_item_id", "product_id", "seller_id"])
        items = items.drop_duplicates(subset=FACTS["order_items"]["id"], keep="last")

        fact_items = items.merge(orders, on="order_id", how="inner", validate="many_to_one")
        print(f"items without a valid order (dropped): {len(items) - len(fact_items)}")
        if fact_items.empty:
            raise ValueError("no order items left after transform")
        counts["fact_order_items"] = write_staging(fact_items, "fact_order_items", {
            "order_id": "TEXT", "order_item_id": "INT",
            "customer_id": "TEXT", "product_id": "TEXT", "seller_id": "TEXT",
            "purchase_date_key": "INT", "delivered_date_key": "INT", "estimated_date_key": "INT",
            "order_status": "TEXT", "price": "NUMERIC(12,2)", "freight_value": "NUMERIC(12,2)",
        })

        # --- fact_payments: order_payments JOIN orders (one row per payment)
        pay = raw["order_payments"]
        for col in ["payment_sequential", "payment_installments", "payment_value"]:
            pay[col] = pd.to_numeric(pay[col], errors="coerce")
        pay["payment_type"] = pay["payment_type"].str.lower()
        pay = pay.dropna(subset=["order_id", "payment_sequential"])
        pay = pay.drop_duplicates(subset=FACTS["payments"]["id"], keep="last")

        order_cols = ["order_id", "customer_id", "purchase_date_key"]
        fact_pay = pay.merge(orders[order_cols], on="order_id", how="inner",
                             validate="many_to_one")
        print(f"payments without a valid order (dropped): {len(pay) - len(fact_pay)}")
        counts["fact_payments"] = write_staging(fact_pay, "fact_payments", {
            "order_id": "TEXT", "payment_sequential": "INT", "customer_id": "TEXT",
            "payment_type": "TEXT", "purchase_date_key": "INT",
            "payment_installments": "INT", "payment_value": "NUMERIC(12,2)",
        })

        # --- fact_reviews: order_reviews JOIN orders (grain = review_id + order_id)
        rev = raw["order_reviews"]
        rev["review_score"] = pd.to_numeric(rev["review_score"], errors="coerce")
        created = pd.to_datetime(rev["review_creation_date"], errors="coerce")
        answered = pd.to_datetime(rev["review_answer_timestamp"], errors="coerce")
        rev["review_date_key"] = to_date_key(created.dt.normalize())
        rev["has_comment"] = (
            rev["review_comment_title"].notna() | rev["review_comment_message"].notna()
        )
        rev["answer_hours"] = ((answered - created).dt.total_seconds() / 3600).round(2)
        rev = rev.dropna(subset=FACTS["reviews"]["id"])
        rev = rev.drop_duplicates(subset=FACTS["reviews"]["id"], keep="last")

        fact_rev = rev.merge(orders[["order_id", "customer_id"]], on="order_id",
                             how="inner", validate="many_to_one")
        print(f"reviews without a valid order (dropped): {len(rev) - len(fact_rev)}")
        counts["fact_reviews"] = write_staging(fact_rev, "fact_reviews", {
            "review_id": "TEXT", "order_id": "TEXT", "customer_id": "TEXT",
            "review_date_key": "INT", "review_score": "INT",
            "has_comment": "BOOLEAN", "answer_hours": "NUMERIC(10,2)",
        })

        # --- dim_payment_type: one key per distinct payment type
        types = pay["payment_type"].dropna().drop_duplicates().sort_values()
        dims["payment_type"] = pd.DataFrame({
            "payment_type_key": range(1, len(types) + 1),
            "payment_type": types,
        })

        # --- dim_date: every day from the first order to the last known date
        used = pd.concat([
            fact_items[["purchase_date", "delivered_date", "estimated_date"]],
            created.dt.normalize().rename("date").to_frame(),
        ])
        day = pd.Series(pd.date_range(used.min().min(), used.max().max()))
        dims["date"] = pd.DataFrame({
            "date_key": to_date_key(day),
            "full_date": day.dt.date,
            "year": day.dt.year,
            "quarter": day.dt.quarter,
            "month": day.dt.month,
            "month_name": day.dt.month_name(),
            "day_name": day.dt.day_name(),
            "is_weekend": day.dt.dayofweek >= 5,
        })
        # the -1 member: "no date" rows in the facts point here
        dims["date"] = pd.concat([
            pd.DataFrame({"date_key": [UNKNOWN_DATE_KEY],
                          "full_date": [datetime(1900, 1, 1).date()]}),
            dims["date"],
        ], ignore_index=True)

        for name, df in dims.items():
            id_col = DIMS[name]["id"]
            df = df.dropna(subset=[id_col]).drop_duplicates(subset=id_col, keep="last")
            counts[name] = write_staging(df, f"dim_{name}", DIMS[name]["cols"])
        return counts

    @task
    def load_dim(name):
        """Task3 - staging -> dw dimension. The database creates the surrogate key."""
        table, id_col = f"dw.dim_{name}", DIMS[name]["id"]
        df = read_df(f"SELECT * FROM staging.airflow_dim_{name}")
        if not UPDATE_DIMS:
            existing = read_df(f"SELECT {id_col} FROM {table}")[id_col]
            df = df[~df[id_col].isin(existing)]
        return upsert_dw(df, table, list(DIMS[name]["cols"]), [id_col])

    @task
    def load_fact(name):
        """Task4 - swap business ids for surrogate keys, then load the fact."""
        spec = FACTS[name]
        df = read_df(f"SELECT * FROM staging.airflow_fact_{name}")
        for col in spec["date_keys"]:
            df[col] = df[col].astype("Int64").fillna(UNKNOWN_DATE_KEY)

        for dim, id_col in spec["lookups"].items():
            key_col = f"{dim}_key"
            lookup = read_df(f"SELECT {key_col}, {id_col} FROM dw.dim_{dim}")
            df = df.merge(lookup, on=id_col, how="left", validate="many_to_one")
            missing = int(df[key_col].isna().sum())
            if missing:
                raise ValueError(f"{missing} {name} rows have no match in dw.dim_{dim}")

        return upsert_dw(df, f"dw.fact_{name}", spec["cols"], spec["id"])

    @task(retries=0)
    def check_load():
        """Every staging fact row is in dw, and the measure totals match."""
        problems = []
        for name, spec in FACTS.items():
            join = " AND ".join(f"f.{c} = s.{c}" for c in spec["id"])
            stg = read_df(
                f"""SELECT count(*) AS n, sum({spec['measure']})::numeric(18,2) AS m
                    FROM staging.airflow_fact_{name}"""
            ).iloc[0].to_dict()
            dw = read_df(
                f"""SELECT count(*) AS n, sum(f.{spec['measure']})::numeric(18,2) AS m
                    FROM staging.airflow_fact_{name} s
                    JOIN dw.fact_{name} f ON {join}"""
            ).iloc[0].to_dict()
            print(f"{name}:  staging {stg}   dw {dw}")
            if stg != dw:
                problems.append(f"{name}: {stg} vs {dw}")
        if problems:
            raise ValueError("staging and dw do not match -> " + " | ".join(problems))

    dims = [load_dim.override(task_id=f"load_dim_{name}")(name) for name in DIMS]
    facts = [load_fact.override(task_id=f"load_fact_{name}")(name) for name in FACTS]
    check_tables() >> extract() >> transform() >> dims
    for fact in facts:
        dims >> fact
    facts >> check_load()


olist_dw_etl()
