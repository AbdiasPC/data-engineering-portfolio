# Superset for the BI prototype: the official image plus the DuckDB and Athena
# drivers, our settings, and the scripts that import and check the dashboards.
# Built by `make runtime-bi` (platform/runtime/compose.yaml), from the repository root.
# The -py312 variant: DuckDB 2 needs Python 3.11+, and the plain tag ships
# Python 3.10. 3.12 matches the pipeline's Python.
ARG SUPERSET_VERSION=6.1.0
FROM apache/superset:${SUPERSET_VERSION}-py312

# DuckDB must be at least the version that wrote the warehouse: an older DuckDB
# can't open a newer file. The Makefile passes the pipeline's version.
ARG DUCKDB_VERSION=2.0.1
ARG DUCKDB_ENGINE_VERSION=0.17.0
# Athena, for the dashboards on AWS: PyAthena 2.x is the line Superset supports
# (SQLAlchemy 1.4). boto3 at a version that reads `aws login` sessions; that
# needs its crt extra (the AWS Common Runtime).
ARG PYATHENA_VERSION=2.25.2
ARG BOTO3_VERSION=1.44.19

USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache \
        "duckdb==${DUCKDB_VERSION}" "duckdb-engine==${DUCKDB_ENGINE_VERSION}" \
        "pyathena[pandas]==${PYATHENA_VERSION}" "boto3[crt]==${BOTO3_VERSION}"
# Fail the build, not the first dashboard, if the login provider can't load
RUN /app/.venv/bin/python -c "import awscrt, pyathena, duckdb"
COPY platform/superset/superset_config.py /app/pythonpath/superset_config.py
COPY platform/superset/import_bundle.py platform/superset/check_dashboards.py /app/bi-tools/
USER superset
