import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from olist_fixture import write_fixture

from retail.olist import load_olist


@pytest.fixture(autouse=True)
def retail_domain(monkeypatch):
    """Monitoring records name their domain; these tests are retail's."""
    monkeypatch.setenv("DATAPLAT_PROJECT", "retail")


@pytest.fixture
def olist_dir(tmp_path):
    return write_fixture(tmp_path / "olist")


@pytest.fixture
def olist(olist_dir):
    return load_olist(olist_dir)


@pytest.fixture
def database_url():
    """A Postgres URL for integration tests, or skip when none is configured."""
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("set TEST_DATABASE_URL to run Postgres tests")
    return url
