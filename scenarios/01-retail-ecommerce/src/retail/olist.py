"""Loading the Olist Brazilian e-commerce dataset.

The dataset (Kaggle ``olistbr/brazilian-ecommerce``) is downloaded by
``make data-download`` into ``data/olist/`` and never committed. This module
reads the CSV files we use, checks that every expected column is present and
gives each column a proper type, so later steps never deal with raw strings.

Known quirks, kept on purpose because a real source has them too:

* ``customer_id`` is generated per order; the real person is
  ``customer_unique_id``.
* ``review_id`` is not unique on its own; a review is identified by
  ``(review_id, order_id)``.
* Some products have no category, and some column names are misspelled in the
  source (``product_name_lenght``); we keep source names here and rename later.
"""

from dataclasses import dataclass
from pathlib import Path

import polars as pl

_TS = pl.Datetime("us")


@dataclass(frozen=True)
class OlistTable:
    """One Olist CSV file and the typed columns we read from it."""

    file: str
    columns: dict[str, pl.DataType]


TABLES: dict[str, OlistTable] = {
    "customers": OlistTable(
        "olist_customers_dataset.csv",
        {
            "customer_id": pl.String,
            "customer_unique_id": pl.String,
            "customer_zip_code_prefix": pl.String,
            "customer_city": pl.String,
            "customer_state": pl.String,
        },
    ),
    "sellers": OlistTable(
        "olist_sellers_dataset.csv",
        {
            "seller_id": pl.String,
            "seller_zip_code_prefix": pl.String,
            "seller_city": pl.String,
            "seller_state": pl.String,
        },
    ),
    "products": OlistTable(
        "olist_products_dataset.csv",
        {
            "product_id": pl.String,
            "product_category_name": pl.String,
            "product_weight_g": pl.Int64,
            "product_length_cm": pl.Int64,
            "product_height_cm": pl.Int64,
            "product_width_cm": pl.Int64,
        },
    ),
    "category_translation": OlistTable(
        "product_category_name_translation.csv",
        {"product_category_name": pl.String, "product_category_name_english": pl.String},
    ),
    "orders": OlistTable(
        "olist_orders_dataset.csv",
        {
            "order_id": pl.String,
            "customer_id": pl.String,
            "order_status": pl.String,
            "order_purchase_timestamp": _TS,
            "order_approved_at": _TS,
            "order_delivered_carrier_date": _TS,
            "order_delivered_customer_date": _TS,
            "order_estimated_delivery_date": _TS,
        },
    ),
    "order_items": OlistTable(
        "olist_order_items_dataset.csv",
        {
            "order_id": pl.String,
            "order_item_id": pl.Int64,
            "product_id": pl.String,
            "seller_id": pl.String,
            "shipping_limit_date": _TS,
            "price": pl.Decimal(12, 2),
            "freight_value": pl.Decimal(12, 2),
        },
    ),
    "payments": OlistTable(
        "olist_order_payments_dataset.csv",
        {
            "order_id": pl.String,
            "payment_sequential": pl.Int64,
            "payment_type": pl.String,
            "payment_installments": pl.Int64,
            "payment_value": pl.Decimal(12, 2),
        },
    ),
    "geolocation": OlistTable(
        "olist_geolocation_dataset.csv",
        {
            "geolocation_zip_code_prefix": pl.String,
            "geolocation_lat": pl.Float64,
            "geolocation_lng": pl.Float64,
        },
    ),
    "reviews": OlistTable(
        "olist_order_reviews_dataset.csv",
        {
            "review_id": pl.String,
            "order_id": pl.String,
            "review_score": pl.Int64,
            "review_creation_date": _TS,
            "review_answer_timestamp": _TS,
        },
    ),
}


class OlistFormatError(ValueError):
    """A file is missing or doesn't have the expected columns."""


def _read(folder: Path, table: OlistTable) -> pl.DataFrame:
    path = folder / table.file
    if not path.exists():
        raise OlistFormatError(f"missing file {path}; run `make data-download` first")

    raw = pl.read_csv(path, infer_schema=False, encoding="utf8")
    missing = sorted(set(table.columns) - set(raw.columns))
    if missing:
        raise OlistFormatError(f"{table.file} is missing columns {missing}")

    typed = []
    for name, dtype in table.columns.items():
        col = pl.col(name).str.strip_chars().replace("", None)
        if dtype == _TS:
            typed.append(col.str.to_datetime("%Y-%m-%d %H:%M:%S", strict=True).alias(name))
        else:
            typed.append(col.cast(dtype, strict=True).alias(name))
    return raw.select(typed)


def load_olist(folder: str | Path) -> dict[str, pl.DataFrame]:
    """Read and type every Olist table we use, keyed by short table name."""
    folder = Path(folder)
    return {name: _read(folder, table) for name, table in TABLES.items()}
