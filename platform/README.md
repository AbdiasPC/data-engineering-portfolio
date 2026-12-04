# Platform

Shared infrastructure that the scenarios run on. Each piece is defined as code, so the whole platform can be rebuilt from scratch.

| Piece | Purpose | Status |
|---|---|---|
| Local AWS emulator (Floci) | Free local stand-in for S3, Lambda, RDS, DynamoDB and more, for development and CI | Planned |
| Orchestration (Airflow on a local kind cluster) | Runs the pipelines on a schedule or when new data arrives | Planned |
| Terraform modules | Reusable infrastructure for both the emulator and real AWS | Planned |
| CI workflows | Lint, tests and infrastructure checks on every pull request | Planned |

## Three environments

| Tier | Where | Used for |
|---|---|---|
| Local | Laptop: emulator, local Kubernetes, DuckDB | Daily development; free |
| CI | GitHub Actions with the emulator | Every pull request; free |
| Cloud | Real AWS, time-boxed | Engine-specific validation, dashboards, cost measurements |
