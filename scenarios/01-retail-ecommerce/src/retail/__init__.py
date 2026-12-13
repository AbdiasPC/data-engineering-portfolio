"""Retail e-commerce scenario: a store database replayed from the Olist dataset."""

import os

# The domain every monitoring record of this package belongs to (dataplat.ops),
# whoever runs it: Airflow, make, or a command typed by hand.
os.environ.setdefault("DATAPLAT_PROJECT", "retail")
