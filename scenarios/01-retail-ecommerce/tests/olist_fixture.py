"""A tiny synthetic dataset shaped exactly like Olist, for tests.

The real dataset isn't committed (license, size), so tests use these files.
They include the quirks the loader and replay must handle: a canceled order,
an order still in transit, an unavailable order, a shared review_id, a product
without a category, empty strings for missing timestamps and accented names.
"""

import csv
from pathlib import Path

from retail.olist import TABLES

ROWS = {
    "customers": [
        ["c1", "u1", "01310", "são paulo", "SP"],
        ["c2", "u1", "01310", "são paulo", "SP"],  # same person, second order
        ["c3", "u2", "20040", "rio de janeiro", "RJ"],
        ["c4", "u3", "30130", "belo horizonte", "MG"],
        ["c5", "u4", "50010", "recife", "PE"],
    ],
    "sellers": [["s1", "13023", "campinas", "SP"], ["s2", "80010", "curitiba", "PR"]],
    "products": [
        ["p1", "beleza_saude", "500", "20", "10", "15"],
        ["p2", "informatica_acessorios", "1200", "30", "10", "20"],
        ["p3", "", "", "", "", ""],  # no category, no dimensions
    ],
    "category_translation": [
        ["beleza_saude", "health_beauty"],
        ["informatica_acessorios", "computers_accessories"],
    ],
    "orders": [
        # delivered, full timeline
        [
            "o1",
            "c1",
            "delivered",
            "2018-01-01 10:00:00",
            "2018-01-01 10:30:00",
            "2018-01-03 08:00:00",
            "2018-01-08 15:00:00",
            "2018-01-15 00:00:00",
        ],
        # delivered later, same customer
        [
            "o2",
            "c2",
            "delivered",
            "2018-02-01 09:00:00",
            "2018-02-01 11:00:00",
            "2018-02-02 12:00:00",
            "2018-02-06 18:00:00",
            "2018-02-20 00:00:00",
        ],
        # canceled after approval, no shipping
        [
            "o3",
            "c3",
            "canceled",
            "2018-02-10 14:00:00",
            "2018-02-10 14:20:00",
            "",
            "",
            "2018-02-28 00:00:00",
        ],
        # shipped, never delivered (still in transit at the end of the data)
        [
            "o4",
            "c4",
            "shipped",
            "2018-03-01 08:00:00",
            "2018-03-01 08:15:00",
            "2018-03-02 10:00:00",
            "",
            "2018-03-20 00:00:00",
        ],
        # unavailable, never approved
        ["o5", "c5", "unavailable", "2018-03-05 20:00:00", "", "", "", "2018-03-25 00:00:00"],
    ],
    "order_items": [
        ["o1", "1", "p1", "s1", "2018-01-03 10:00:00", "49.90", "8.72"],
        ["o1", "2", "p2", "s2", "2018-01-03 10:00:00", "129.00", "12.50"],
        ["o2", "1", "p1", "s1", "2018-02-03 10:00:00", "45.00", "8.72"],
        ["o3", "1", "p3", "s2", "2018-02-12 10:00:00", "19.99", "5.00"],
        ["o4", "1", "p2", "s2", "2018-03-03 10:00:00", "139.00", "15.10"],
    ],
    "payments": [
        ["o1", "1", "credit_card", "3", "150.12"],
        ["o1", "2", "voucher", "1", "50.00"],
        ["o2", "1", "boleto", "1", "53.72"],
        ["o3", "1", "credit_card", "1", "24.99"],
        ["o4", "1", "credit_card", "6", "154.10"],
        ["o5", "1", "credit_card", "1", "10.00"],
    ],
    "geolocation": [
        ["01310", "-23.5614", "-46.6559"],  # são paulo
        ["01310", "-23.5620", "-46.6550"],  # several points per prefix
        ["01310", "48.8566", "2.3522"],  # a point outside Brazil, ignored
        ["20040", "-22.9035", "-43.1780"],  # rio de janeiro
        ["30130", "-19.9245", "-43.9352"],  # belo horizonte
        ["13023", "-22.8920", "-47.0640"],  # campinas
        ["80010", "-25.4290", "-49.2710"],  # curitiba
        # 50010 (recife) has no location: distance stays empty
    ],
    "reviews": [
        ["r1", "o1", "5", "2018-01-09 00:00:00", "2018-01-10 12:00:00"],
        ["r2", "o2", "4", "2018-02-07 00:00:00", "2018-02-08 09:00:00"],
        ["r2", "o3", "1", "2018-02-15 00:00:00", "2018-02-15 20:00:00"],  # shared id
    ],
}


def write_fixture(folder: Path) -> Path:
    """Write the synthetic Olist files into ``folder`` and return it."""
    folder.mkdir(parents=True, exist_ok=True)
    for name, table in TABLES.items():
        header = list(table.columns)
        if name == "products":  # real file has extra columns we don't read
            header = [*header, "product_photos_qty"]
        with (folder / table.file).open("w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(header)
            for row in ROWS[name]:
                writer.writerow([*row, "1"] if name == "products" else row)
    return folder
