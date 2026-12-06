# Platform

Shared infrastructure that the scenarios run on. Each piece is defined as code, so the whole platform can be rebuilt from scratch.

| Piece | Purpose | Status |
|---|---|---|
| Local AWS emulator (Floci) | Free local stand-in for S3, DynamoDB, Glue and more, for development and CI | Done |
| [Orchestration (Airflow on a local kind cluster)](airflow/) | Runs the pipelines on a schedule, one simulated day per run | Done |
| [Terraform](terraform/) | The retail storage (lake bucket, state table, catalog) as code, applied to Floci; the AWS environment follows in the cloud step | Done (local) |
| Superset (`superset/`) | Local BI: the official image with the DuckDB driver, plus scripts to import and check the generated dashboards ([retail dashboards](../scenarios/01-retail-ecommerce/bi/)) | Done |
| CI workflows | Lint, tests, DAG checks, Airflow on kind end to end, Terraform on Floci with the pipeline on emulated AWS, Superset dashboards checked in a browser | Done |

## Three environments

| Tier | Where | Used for |
|---|---|---|
| Local | Laptop: emulator, local Kubernetes, DuckDB | Daily development; free |
| CI | GitHub Actions with the emulator | Every pull request; free |
| Cloud | Real AWS, time-boxed | Engine-specific validation, dashboards, cost measurements |
