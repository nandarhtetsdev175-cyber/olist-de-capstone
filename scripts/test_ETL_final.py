"""Tests for scripts/ETL_final_test.py — the ETL pipeline.

Run from the project root:
    .venv/bin/python -m pytest tests/test_ETL_final.py -v
"""
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

import ETL_final_test as etl


def make_row(**overrides):
    row = {
        "order_id": "o1",
        "customer_id": "c1",
        "order_status": "delivered",
        "order_purchase_timestamp": "2017-10-02 10:56:33",
        "order_approved_at": "2017-10-02 11:00:00",
        "order_delivered_carrier_date": "2017-10-05 09:00:00",
        "order_delivered_customer_date": "2017-10-10 14:00:00",
        "order_estimated_delivery_date": "2017-10-20 00:00:00",
    }
    row.update(overrides)
    return row


def make_df(rows=None):
    return pd.DataFrame(rows if rows is not None else [make_row()], dtype=str)


# ---------- transform: happy path ----------

def test_transform_happy_path():
    df = etl.transform(make_df())

    assert len(df) == 1
    r = df.iloc[0]
    assert r["purchased_at"] == pd.Timestamp("2017-10-02 10:56:33")
    assert r["delivery_days"] == 8
    assert r["is_late"] == False
    assert r["_source_file"] == etl.SOURCE_FILE
    assert r["_run_id"] == etl.RUN_ID
    assert list(df.columns) == [
        "order_id", "customer_id", "order_status", "purchased_at", "approved_at",
        "shipped_at", "delivered_at", "estimated_delivery_at", "delivery_days",
        "is_late", "_source_file", "_run_id",
    ]


def test_transform_is_late_true_and_na():
    rows = [
        make_row(order_id="o1", order_delivered_customer_date="2017-10-25 00:00:00"),
        make_row(order_id="o2", order_delivered_customer_date="",
                 order_status="shipped"),
    ]
    df = etl.transform(make_df(rows)).set_index("order_id")
    assert df.loc["o1", "is_late"] == True
    assert pd.isna(df.loc["o2", "is_late"])  # not delivered yet -> NA, not False


# ---------- transform: quality gates ----------

@pytest.mark.parametrize("override,reason", [
    ({"order_id": None}, "missing order_id"),        # empty cell in CSV -> NaN
    ({"customer_id": None}, "missing customer_id"),
    ({"order_status": "bogus"}, "unknown order_status"),
    ({"order_purchase_timestamp": "not a date"}, "invalid purchase date"),
])
def test_transform_drops_bad_rows(override, reason, caplog):
    df = etl.transform(make_df([make_row(**override)]))
    assert len(df) == 0


def test_transform_drops_duplicate_order_id():
    df = etl.transform(make_df([make_row(), make_row()]))
    assert len(df) == 1  # first occurrence kept


def test_transform_trims_and_lowercases():
    df = etl.transform(make_df([make_row(order_status="  DELIVERED  ")]))
    assert df.iloc[0]["order_status"] == "delivered"


def test_transform_keeps_empty_approved_at():
    df = etl.transform(make_df([make_row(order_approved_at="", order_status="canceled")]))
    assert len(df) == 1
    assert pd.isna(df.iloc[0]["approved_at"])


# ---------- drop_bad_rows ----------

def test_drop_bad_rows_removes_and_copies():
    df = make_df([make_row(order_id="a"), make_row(order_id="b")])
    out = etl.drop_bad_rows(df, df["order_id"] == "a", "test")
    assert list(out["order_id"]) == ["b"]
    out.loc[0, "order_id"] = "x"          # mutating the copy...
    assert df.iloc[1]["order_id"] == "b"  # ...does not touch the original


# ---------- find_changes ----------

def test_find_changes_builds_sql_and_returns_counts():
    conn = MagicMock()
    conn.execute.return_value.scalar.return_value = 3
    fake_changes = pd.DataFrame({"order_id": ["o1"], "column_name": ["order_status"],
                                 "old_value": ["shipped"], "new_value": ["delivered"]})
    with patch("pandas.read_sql", return_value=fake_changes) as mock_read:
        new_count, changes = etl.find_changes(conn)

    assert new_count == 3
    assert changes.equals(fake_changes)
    sql = str(mock_read.call_args[0][0])
    for col in etl.COMPARE_COLUMNS:
        assert f"'{col}'" in sql
    assert "CAST(t.delivery_days AS INTEGER)" in sql
    assert "CAST(t.is_late AS BOOLEAN)" in sql


# ---------- extract ----------

def test_extract_missing_file_raises(tmp_path, caplog):
    with patch.object(etl, "ORDERS_FILE", tmp_path / "nope.csv"):
        with pytest.raises(FileNotFoundError):
            etl.extract()


def test_extract_reads_csv_as_strings(tmp_path):
    csv = tmp_path / "orders.csv"
    csv.write_text("order_id,customer_id\n001,c1\n")
    with patch.object(etl, "ORDERS_FILE", csv):
        df = etl.extract()
    assert df["order_id"].iloc[0] == "001"  # leading zero kept -> dtype=str


# ---------- load (mocked DB) ----------

def test_load_runs_full_upsert_sequence():
    conn = MagicMock()
    conn.execute.return_value.scalar.return_value = 1
    engine = MagicMock()
    engine.begin.return_value.__enter__.return_value = conn

    df = etl.transform(make_df())
    empty_changes = pd.DataFrame(columns=["order_id", "column_name",
                                          "old_value", "new_value"])
    with patch.object(etl, "create_engine", return_value=engine), \
         patch.object(etl, "find_changes", return_value=(1, empty_changes)), \
         patch.object(pd.DataFrame, "to_sql") as mock_to_sql:
        etl.load(df)

    conn.exec_driver_sql.assert_called_once_with(etl.CREATE_TABLE_SQL)
    mock_to_sql.assert_called_once()
    assert mock_to_sql.call_args[0][0] == "_tmp_orders"
    executed = [str(c[0][0]) for c in conn.execute.call_args_list]
    assert any("DROP TABLE staging._tmp_orders" in s for s in executed)


def test_load_raises_and_logs_on_db_error(caplog):
    engine = MagicMock()
    engine.begin.return_value.__enter__.side_effect = RuntimeError("db down")
    with patch.object(etl, "create_engine", return_value=engine), \
         pytest.raises(RuntimeError):
        etl.load(etl.transform(make_df()))
    assert "Load failed" in caplog.text
