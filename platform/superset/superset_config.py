"""Superset settings for the local BI prototype (make bi-up).

Single container, metadata in a SQLite file under data/superset, so dashboards
and users survive restarts. Fine for one person on a laptop; a shared or
production setup would use Postgres for metadata and Redis for caching.
"""

import os

# Signs sessions and encrypts stored secrets. make bi-up generates one per
# machine (data/superset/secret_key); it never goes in git.
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SUPERSET_HOME = os.environ.get("SUPERSET_HOME", "/app/superset_home")
SQLALCHEMY_DATABASE_URI = f"sqlite:///{SUPERSET_HOME}/superset.db?check_same_thread=false"

# Native dashboard filters and cross-filtering between charts
FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "ENABLE_TEMPLATE_PROCESSING": False,
}

# Brazilian data: show amounts with a thousands separator, no currency guessing
DEFAULT_TIME_FILTER = "No filter"

# Local only: no CSRF exemptions, no public role, no example data
PUBLIC_ROLE_LIKE = None
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False  # plain http://localhost
