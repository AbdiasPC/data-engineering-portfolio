#!/usr/bin/env bash
# Write the settings Docker Compose reads for the runtime (platform/runtime/
# compose.yaml) into DIR/runtime.env. Run by make runtime-up and make runtime-bi.
#
#   write-env.sh local DIR   folder lake and state; the store is the retail-db
#                            container (make db-up), for CI and laptops
#   write-env.sh aws DIR     on the VM: the account's lake, the etl_control
#                            table, and the RDS store, found with the VM's role
#
# Secrets (Airflow's metadata password, Fernet and JWT keys, both admin
# passwords, Superset's secret key) are generated once into DIR/secrets.env and
# kept, readable only by you. The store's password is never written here: on
# AWS, each task reads the current one from Secrets Manager.
set -euo pipefail

mode=${1:?usage: write-env.sh local|aws DIR}
dir=${2:?usage: write-env.sh local|aws DIR}
umask 077
mkdir -p "$dir"

secrets="$dir/secrets.env"
if [[ ! -s "$secrets" ]]; then
  {
    echo "AIRFLOW_DB_PASSWORD=$(openssl rand -hex 24)"
    # Fernet: 32 random bytes, URL-safe base64
    echo "AIRFLOW_FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')"
    echo "AIRFLOW_JWT_SECRET=$(openssl rand -hex 32)"
    echo "AIRFLOW_API_SECRET_KEY=$(openssl rand -hex 32)"
    echo "AIRFLOW_ADMIN_PASSWORD=$(openssl rand -hex 12)"
    echo "SUPERSET_SECRET_KEY=$(openssl rand -hex 32)"
    echo "SUPERSET_ADMIN_PASSWORD=$(openssl rand -hex 12)"
  } >"$secrets.tmp"
  mv "$secrets.tmp" "$secrets"
fi

region=${AWS_REGION:-us-east-2}
case "$mode" in
  local)
    settings=(
      "RETAIL_DATABASE_URL=postgresql://postgres:postgres@retail-db:5432/postgres"
      "RETAIL_LAKE_URL=file:///opt/retail/data/lake"
      "RETAIL_STATE_URL=file:///opt/retail/data/state"
    )
    ;;
  aws)
    account=$(aws sts get-caller-identity --query Account --output text)
    read -r host port secret_arn < <(aws rds describe-db-instances --region "$region" \
      --db-instance-identifier "${STORE_DB:-retail-runtime-store}" --output text \
      --query 'DBInstances[0].[Endpoint.Address,Endpoint.Port,MasterUserSecret.SecretArn]')
    settings=(
      "RETAIL_DATABASE_HOST=$host:$port"
      "RETAIL_DATABASE_SECRET_ARN=$secret_arn"
      "RETAIL_LAKE_URL=s3://retail-lake-$account-$region"
      "RETAIL_STATE_URL=dynamodb://etl_control"
      "RETAIL_ALERTS_TOPIC_ARN=arn:aws:sns:$region:$account:retail-alerts"
      "RETAIL_METRICS_NAMESPACE=Retail"
    )
    ;;
  *)
    echo "mode must be local or aws, not $mode" >&2
    exit 1
    ;;
esac

{
  echo "# Written by platform/runtime/write-env.sh ($mode); regenerated on every make runtime-up"
  printf '%s\n' "${settings[@]}"
  echo "AWS_REGION=$region"
  echo "RUNTIME_UID=$(id -u)"
  echo "DUCKDB_VERSION=${DUCKDB_VERSION:?set DUCKDB_VERSION, the version in uv.lock}"
  cat "$secrets"
} >"$dir/runtime.env.tmp"
mv "$dir/runtime.env.tmp" "$dir/runtime.env"
