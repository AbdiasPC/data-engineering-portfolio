import pytest


@pytest.fixture(autouse=True)
def a_domain(monkeypatch):
    """Monitoring records name their domain: the platform's tests use a made-up one."""
    monkeypatch.setenv("DATAPLAT_PROJECT", "demo")
