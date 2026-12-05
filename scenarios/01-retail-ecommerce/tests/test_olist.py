from datetime import datetime
from decimal import Decimal

import polars as pl
import pytest

from retail.olist import TABLES, OlistFormatError, load_olist


def test_loads_every_table_with_expected_columns(olist):
    assert set(olist) == set(TABLES)
    for name, table in TABLES.items():
        assert olist[name].columns == list(table.columns)


def test_types_are_applied(olist):
    orders = olist["orders"]
    assert orders.schema["order_purchase_timestamp"] == pl.Datetime("us")
    assert orders.filter(pl.col("order_id") == "o1")["order_purchase_timestamp"][0] == datetime(
        2018, 1, 1, 10
    )
    assert olist["order_items"]["price"][0] == Decimal("49.90")
    assert olist["products"].schema["product_weight_g"] == pl.Int64


def test_empty_strings_become_nulls(olist):
    o5 = olist["orders"].filter(pl.col("order_id") == "o5")
    assert o5["order_approved_at"][0] is None
    p3 = olist["products"].filter(pl.col("product_id") == "p3")
    assert p3["product_category_name"][0] is None
    assert p3["product_weight_g"][0] is None


def test_accents_are_preserved(olist):
    assert "são paulo" in olist["customers"]["customer_city"].to_list()


def test_extra_source_columns_are_ignored(olist):
    assert "product_photos_qty" not in olist["products"].columns


def test_missing_file_explains_how_to_get_it(olist_dir):
    (olist_dir / TABLES["orders"].file).unlink()
    with pytest.raises(OlistFormatError, match="make data-download"):
        load_olist(olist_dir)


def test_missing_column_is_reported(olist_dir):
    path = olist_dir / TABLES["sellers"].file
    lines = path.read_text(encoding="utf-8").splitlines()
    lines[0] = lines[0].replace("seller_state", "state")
    path.write_text("\n".join(lines), encoding="utf-8")
    with pytest.raises(OlistFormatError, match="seller_state"):
        load_olist(olist_dir)


def test_bad_timestamp_fails_loudly(olist_dir):
    path = olist_dir / TABLES["orders"].file
    path.write_text(
        path.read_text(encoding="utf-8").replace("2018-01-01 10:00:00", "01/01/2018 10:00"),
        encoding="utf-8",
    )
    with pytest.raises(pl.exceptions.InvalidOperationError):
        load_olist(olist_dir)
