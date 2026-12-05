# Airflow image for the local kind cluster: the official image plus the
# pipeline code, the dbt project and the DAGs. Build it from the repository
# root (make airflow-image).
#
# The pipeline gets its own virtualenv (/opt/pipeline), separate from
# Airflow's, so dbt, Polars and Airflow never have to agree on versions.
ARG AIRFLOW_VERSION=3.2.2
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

USER root
COPY pyproject.toml README.md LICENSE /src/
COPY simulator/src /src/simulator/src
COPY scenarios/01-retail-ecommerce/src /src/scenarios/01-retail-ecommerce/src
# PIP_USER=false: the base image sets PIP_USER=true for Airflow's own installs,
# which a virtualenv refuses.
RUN python -m venv /opt/pipeline \
    && PIP_USER=false /opt/pipeline/bin/pip install --no-cache-dir /src \
    && rm -rf /src

COPY scenarios/01-retail-ecommerce/dbt /opt/retail/dbt
COPY platform/airflow/dags /opt/airflow/dags

USER airflow
