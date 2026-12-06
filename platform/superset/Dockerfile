# Superset for the local BI prototype: the official image plus the DuckDB
# driver, our settings, and the scripts that import and check the dashboards.
# Built by `make bi-up`, from the repository root.
# The -py312 variant: DuckDB 2 needs Python 3.11+, and the plain tag ships
# Python 3.10. 3.12 matches the pipeline's Python.
ARG SUPERSET_VERSION=6.1.0
FROM apache/superset:${SUPERSET_VERSION}-py312

# DuckDB must be at least the version that wrote the warehouse: an older DuckDB
# can't open a newer file. The Makefile passes the pipeline's version.
ARG DUCKDB_VERSION=2.0.1
ARG DUCKDB_ENGINE_VERSION=0.17.0

USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache \
        "duckdb==${DUCKDB_VERSION}" "duckdb-engine==${DUCKDB_ENGINE_VERSION}"
COPY platform/superset/superset_config.py /app/pythonpath/superset_config.py
COPY platform/superset/import_bundle.py platform/superset/check_dashboards.py /app/bi-tools/
USER superset
