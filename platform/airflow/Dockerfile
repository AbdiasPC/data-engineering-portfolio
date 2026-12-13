# Airflow image for the local kind cluster: the official image plus the
# pipeline code, the dbt project and the DAGs. Build it from the repository
# root (make airflow-image).
#
# The pipeline gets its own virtualenv (/opt/pipeline), separate from
# Airflow's, so dbt, Polars and Airflow never have to agree on versions.
ARG AIRFLOW_VERSION=3.2.2
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

USER root
COPY pyproject.toml uv.lock README.md LICENSE /src/
COPY simulator/src /src/simulator/src
COPY platform/dataplat/src /src/platform/dataplat/src
COPY scenarios/01-retail-ecommerce/src /src/scenarios/01-retail-ecommerce/src
# The pipeline gets the exact versions in uv.lock, the ones the tests and CI ran
# with: uv (only for this step) turns the lock into pip constraints.
# PIP_USER=false: the base image sets PIP_USER=true for Airflow's own installs,
# which a virtualenv refuses.
RUN python -m venv /opt/pipeline \
    && export PIP_USER=false \
    && python -m venv /tmp/uv && /tmp/uv/bin/pip install --no-cache-dir "uv==0.13.13" \
    && /tmp/uv/bin/uv export --project /src --frozen --no-emit-project --no-hashes \
        -o /tmp/constraints.txt \
    && /opt/pipeline/bin/pip install --no-cache-dir /src --constraint /tmp/constraints.txt \
    && rm -rf /src /tmp/uv /tmp/constraints.txt

COPY scenarios/01-retail-ecommerce/dbt /opt/retail/dbt
COPY platform/airflow/dags /opt/airflow/dags

USER airflow
