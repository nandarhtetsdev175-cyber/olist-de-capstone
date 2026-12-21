import json
from pathlib import Path
import os
import pandas as pd
from dotenv import load_dotenv
import shutil
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

data_dir = os.getenv("DATA_DIR")
output_dir =os.getenv("OUTPUT_DIR")
if not data_dir or not output_dir:
    raise RuntimeError("DATA_DIR and OUTPUT_DIR must be set in the .env file in the project root.")

DATA_DIR = BASE_DIR / data_dir
OUT_DIR = BASE_DIR/ output_dir 
CSV_PATH = DATA_DIR / "olist_orders_dataset.csv"
print("=" * 60)
print("orders+customers -> partitioned by customer_state")
print("=" * 60)

# read order
orders = pd.read_csv(DATA_DIR /"olist_orders_dataset.csv",
                     encoding="utf_8",
                     dtype={"order_id": "string",
                            "customer_id": "string"},
                     parse_dates=["order_purchase_timestamp",
                                    "order_approved_at",
                                    "order_delivered_carrier_date",
                                    "order_delivered_customer_date",
                                    "order_estimated_delivery_date"],
                     )
#read customers
customers = pd.read_csv(DATA_DIR /"olist_customers_dataset.csv",
                     encoding="utf_8",
                      dtype={"customer_id": "string",
                                "customer_unique_id": "string",
                                "customer_zip_code_prefix": "string"},
                     )

#join customers+ orders
df = orders.merge(customers[["customer_id", "customer_state", "customer_city"]],
                  on="customer_id",
                  how="left")

print(f"joined rows: {len(df)}")
print("orders without a customer match:",
      df["customer_state"].isna().sum())

 # write partitioned parquet by customer state
part_dir = OUT_DIR / "sales_by_customer_state"
shutil.rmtree(part_dir, ignore_errors=True)
df.to_parquet(part_dir, partition_cols=["customer_state"], index=False)

# folder count = one folder per distinct state
state_dirs = [p for p in part_dir.iterdir() if p.is_dir()]
print(f"partition folders: {len(state_dirs)}")
print(sorted(p.name for p in state_dirs))

# read back only SP using filters 
sp = pd.read_parquet(part_dir,filters=[("customer_state", "==", "SP")])
print(f"SP rows: {len(sp)}")

print("expected SP rows from df:", (df["customer_state"] == "SP").sum())
