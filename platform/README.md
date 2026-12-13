# Platform

Shared infrastructure that the scenarios run on. Each piece is defined as code, so the whole platform can be rebuilt from scratch.

| Piece | Purpose | Status |
|---|---|---|
| [dataplat](dataplat/) | The shared Python: lake and state stores, monitoring, catalog, publishing, costs and alerts, used by every domain | Done |
| Local AWS emulator (Floci) | Free local stand-in for S3, DynamoDB, Glue and more, for development and CI | Done |
| [Runtime (Docker Compose on an AWS VM)](runtime/) | Airflow and Superset, always on, reached through Systems Manager; the same stack runs in CI | Done |
| [Orchestration (Airflow)](airflow/) | The DAG: one simulated day per run, every hour | Done |
| [Terraform](terraform/) | The retail storage (lake bucket, state table, catalog) as code, applied to Floci and to real AWS (`envs/aws`, plus Athena, the VM and the store on RDS) | Done |
| Superset (`superset/`) | BI: the official image with the Athena and DuckDB drivers, plus scripts to import and check the generated dashboards ([retail dashboards](../scenarios/01-retail-ecommerce/bi/)) | Done |
| CI workflows | Lint, tests, DAG checks, the runtime end to end on Compose (Airflow, then Superset checked in a browser), Terraform on Floci with the pipeline on emulated AWS, Terraform plan and approved apply on AWS | Done |

## Where things run

| Tier | Where | Used for |
|---|---|---|
| Cloud | Real AWS: the VM, RDS, S3, DynamoDB, Glue, Athena | Where the project runs, every hour; about $82 a month from credits, pausable |
| CI | GitHub Actions: the same Compose stack on a folder lake, the emulator for Terraform | Every pull request; free |
| Laptop | Optional: the same stack with `RUNTIME_MODE=local`, or the `make` pipeline | Trying a change before a pull request |
