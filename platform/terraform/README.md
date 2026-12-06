# Terraform: the retail scenario's storage

Terraform owns every piece of infrastructure the pipeline uses. The pipeline only reads and writes; it never creates a bucket or a table. If one is missing, it stops with a message pointing here. That keeps what exists equal to what this code says, and the pipeline's permissions small: on AWS it won't need the right to create buckets.

```
platform/terraform/
├── modules/retail_data/   # what the scenario needs, written once
└── envs/
    └── local/             # that module on Floci, the AWS emulator on your machine
```

`envs/aws` (the same module on real AWS, with remote state) arrives with the cloud window. The module doesn't change; only the provider settings do.

## What it creates

| Resource | Name (local) | Settings |
|---|---|---|
| S3 bucket: the data lake | `retail-lake` | Versioning, with old versions expiring after 30 days. Encrypted at rest (SSE-S3). All public access blocked. Unfinished uploads cleaned up after 7 days. |
| DynamoDB table: extraction state | `etl_control` | Key `source_table`, on-demand billing, point-in-time recovery. Holds each table's watermark and run lock. |
| Glue catalog database | `retail_lake` | Where Athena will find the lake's tables in the cloud step. |

Everything is tagged with project, scenario, environment and `managed_by = terraform`.

## Run it on Floci

```bash
make infra-up        # start Floci (pinned, data kept in data/floci) and apply Terraform
make ingest FLOCI=1  # the pipeline, on emulated S3 and DynamoDB
make transform FLOCI=1
make infra-plan      # what Terraform would change: nothing, if all is in sync
```

`FLOCI=1` switches the lake to `s3://retail-lake`, the state to `dynamodb://etl_control`, and dbt to its `s3` target, which reads the lake straight from S3 through DuckDB. Without it, everything stays in local folders, as before.

| Command | What it does |
|---|---|
| `make infra-up` | Starts Floci, then `terraform init` and `apply`. Safe to repeat. |
| `make infra-plan` | Shows differences between the code and what exists. |
| `make infra-check` | `terraform fmt` and `validate`; needs no emulator. |
| `make floci-down` | Stops Floci. Its data stays in `data/floci` for the next `make infra-up`. |
| `make infra-destroy` | Deletes the bucket, table and catalog, **with their data**. |

Terraform itself comes from `make tools` (pinned version, checksum verified), like kind and Helm. The local state file lives in `envs/local` and is git-ignored.

## Airflow on Floci

The DAG reads the lake and state locations from `RETAIL_LAKE_URL` and `RETAIL_STATE_URL`. Uncomment the Floci block in [`../airflow/values.yaml`](../airflow/values.yaml), then run `make airflow-up`. Floci joins the cluster's network as `floci`.

## Checks

The **Floci and Terraform** workflow (`.github/workflows/floci-terraform.yml`) runs on every pull request that touches the infrastructure or the pipeline:

1. `terraform fmt` and `validate`.
2. The pipeline refuses to run before Terraform has created anything.
3. `make infra-up` builds everything on Floci.
4. The pipeline runs on S3 and DynamoDB: backfill, replay, extraction, compaction and dbt. The workflow then checks the lake objects, the watermarks and the gold tables.
5. `terraform plan` reports no drift.
6. Floci restarts, and both the data and the plan survive.
