"""
1 Write hw_currencies.py. Read DATA_DIR, OUTPUT_DIR and EXCHANGE_API_KEY from .env.

​2 Loop over CURRENCIES: add price_<code>, save order_items_<name>.parquet right away.

​3 Record each failure with the reason, print a run report, save failed_currencies.json.

​4 Change japanese_yen to "JPN" and run again - only that currency should run.

​+ Bonus: break the API key. Stop after 3 failures; explain in one line why all failed."""

import json
import os
import time
from pathlib import Path

import pandas as pd
import requests
import truststore
from dotenv import load_dotenv

truststore.inject_into_ssl()

# ---------- settings from .env ----------
BASE_DIR = Path(__file__).resolve().parent.parent   # scripts/ -> project root
load_dotenv(BASE_DIR / ".env")                      # read .env into environment variables

data_dir = os.getenv("DATA_DIR")
output_dir = os.getenv("OUTPUT_DIR")
EXCHANGE_API_URL = os.getenv("EXCHANGE_API_URL", "https://v6.exchangerate-api.com/v6").strip().rstrip("/")
EXCHANGE_API_KEY = os.getenv("EXCHANGE_API_KEY")
if not data_dir or not output_dir or not EXCHANGE_API_KEY:
    raise RuntimeError("DATA_DIR, OUTPUT_DIR and EXCHANGE_API_KEY must be set in the .env file in the project root.")

ITEMS_CSV = BASE_DIR / data_dir / "olist_order_items_dataset.csv"
OUT_DIR = BASE_DIR / output_dir / "currencies"
OUT_DIR.mkdir(parents=True, exist_ok=True)

FAILED_FILE = OUT_DIR / "failed_currencies.json"
MAX_FAILURES = 3                                    # our own limit: 3 failures = probably one shared cause
RETRY_CODES = {429, 500, 502, 503, 504}             # temporary: retry with backoff
MAX_TRIES = 3

CURRENCIES = {
    "us_dollar":     "USD",
    "euro":          "EUR",
    "japanese_yen":  "JPY",
    "british_pound": "GBP",
    "myanmar_kyat":  "MMK",   # broken on purpose for Run 1 (the real code is MMK)
}
# 4 rerun only what failed last time
if FAILED_FILE.exists():
    previous = json.loads(FAILED_FILE.read_text())
    CURRENCIES = {n: c for n, c in CURRENCIES.items() if n in previous}
    print("Rerunning only previous failures:", list(CURRENCIES))
    
# call exchange rate api
def get_brl_rate(code):
    """Return today's value of 1 BRL in `code`.

    Retry what is temporary (429, 5xx, timeout) with backoff,
    give up at once on what is permanent (bad key, unsupported code).
    Raises RuntimeError with the reason on failure.
    """
    url = f"{EXCHANGE_API_URL}/{EXCHANGE_API_KEY}/pair/BRL/{code}"
    for attempt in range(1, MAX_TRIES + 1):
        try:
            r = requests.get(url, timeout=15)
        except (requests.Timeout, requests.ConnectionError) as e:
            reason = f"{type(e).__name__}"
            if attempt == MAX_TRIES:
                raise RuntimeError(reason) from None
        else:
            if r.status_code in RETRY_CODES:
                reason = f"HTTP {r.status_code}"
                if attempt == MAX_TRIES:
                    raise RuntimeError(reason)
            else:
                try:
                    data = r.json()
                except ValueError:
                    raise RuntimeError(f"HTTP {r.status_code} {r.reason} (response was not JSON)") from None
                if data.get("result") != "success":
                  
                    raise RuntimeError(f"HTTP {r.status_code}: {data.get('error-type')}")
                return float(data["conversion_rate"])
        time.sleep(2 ** (attempt - 1)) 
        # backoff: 1s, 2s
# ---------- the loop ----------
items = pd.read_csv(ITEMS_CSV) # read items from order_items csv
ok, failed, skipped = {}, {}, {}
currency_list = list(CURRENCIES.items())
for index, (name, code) in enumerate(currency_list):
    try:
        rate = get_brl_rate(code)
        df = items.copy()
        df[f"price_{code.lower()}"] = (df["price"] * rate).round(2)
        out_path = OUT_DIR / f"order_items_{name}.parquet"
        df.to_parquet(out_path, index=False)                 # save now
        ok[name] = rate
        print(f"OK    {name:<14} 1 BRL = {rate} {code} -> {out_path.name}")
    except Exception as e:
        failed[name] = f"{type(e).__name__}: {e}"            # record why
        print(f"FAIL  {name:<14} {type(e).__name__}: {e}")
        if len(failed) >= MAX_FAILURES:                      # add skipped items 
            print(f"\nSTOP: {len(failed)} currencies failed - probably one shared cause. "
                  "Check EXCHANGE_API_KEY in .env.")
            skipped = {
                remaining_name: "Not attempted: stopped after reaching the failure limit"
                for remaining_name, _ in currency_list[index + 1:]
            }
            break
        
# ---------- run report ----------
print("\n========== RUN REPORT ==========")
print(f"OK: {len(ok)}  FAILED: {len(failed)}  SKIPPED: {len(skipped)}")
for name, reason in {**failed, **skipped}.items(): 
    print(f"  - {name}: {reason[:70]}")
# ---------- save the rerun list ----------
pending = {**failed, **skipped}
if pending:
    FAILED_FILE.write_text(json.dumps(pending, indent=2))
    print(f"\nSaved {len(pending)} failed or skipped currencies to {FAILED_FILE.name} - fix them, then run again.")
elif FAILED_FILE.exists():
    FAILED_FILE.unlink()
    print("\nAll failures fixed - failed_currencies.json removed.")