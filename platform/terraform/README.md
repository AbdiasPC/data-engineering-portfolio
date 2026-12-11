# Terraform: the retail scenario's storage

Terraform owns every piece of infrastructure the pipeline uses. The pipeline only reads and writes; it never creates a bucket or a table. If one is missing, it stops with a message pointing here. That keeps what exists equal to what this code says, and the pipeline's permissions small: on AWS it won't need the right to create buckets.

```
platform/terraform/
├── modules/retail_data/   # what the scenario needs, written once
├── modules/retail_analytics/  # Athena workgroup and results bucket (AWS only)
└── envs/
    ├── local/             # that module on Floci, the AWS emulator on your machine
    ├── aws-bootstrap/     # once: the S3 bucket that holds envs/aws's state
    └── aws/               # that module on the real AWS account, state in S3
```

The module is the same everywhere; only the provider settings change.

## What it creates

| Resource | Name (local) | Settings |
|---|---|---|
| S3 bucket: the data lake | `retail-lake` | Versioning, with old versions expiring after 30 days. Raw landings (`raw/`) expire after 60 days. Encrypted at rest (SSE-S3). All public access blocked. Unfinished uploads cleaned up after 7 days. |
| DynamoDB table: extraction state | `etl_control` | Key `source_table`, on-demand billing, point-in-time recovery. Holds each table's watermark and run lock. |
| Glue catalog database | `retail_lake` | Where Athena will find the lake's tables in the cloud step. |
| Glue catalog database | `data_ops` | Monitoring tables shared by every project (`retail_executions`, `retail_step_details`, …), from the `data_ops` module. |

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

## Run it on AWS

The account is a "Sign up for AWS (new)" project in `us-east-2`. Its access is set up with no access keys at all:

1. **`make aws-login`** runs `aws login`, which opens the browser. You sign in with the normal console login (AWS Builder ID and MFA) and pick the project. The AWS CLI then holds short-lived credentials and refreshes them for up to 12 hours. The target also writes a second profile, `portfolio-tf`, through which Terraform borrows those credentials (`credential_process`). It ends by showing the account and identity in use.
2. **`make aws-bootstrap`** (once) creates the bucket for Terraform's state, `dep-tfstate-<account>-us-east-2`: versioned, encrypted, private, and protected from `destroy`.
3. **`make aws-plan`**, then **`make aws-apply`**, create the same bucket, table and catalog as on Floci. The lake bucket is `retail-lake-<account>-us-east-2`, because bucket names are global. The plan is saved to a file, and apply carries out exactly that file after showing it again and asking for `yes`. If anything changed in AWS or the state since the plan, Terraform refuses it and you plan again.

| Command | What it does |
|---|---|
| `make aws-login` / `make aws-logout` | Sign the CLI in or out on this machine. |
| `make aws-whoami` | The account and identity Terraform will use. |
| `make aws-plan` | What would change on AWS, saved as a plan; changes nothing. Says so when there's nothing to apply. |
| `make aws-apply` | Carry out exactly the saved plan, after you confirm. |
| `make aws-destroy` | Lift the deletion protection, then delete everything, data included. Asks twice. |

### Terraform from CI, with no stored keys

`.github/workflows/aws-terraform.yml` runs Terraform for `envs/aws` from GitHub Actions. Each job signs in through **OIDC**: GitHub issues a short-lived token, and AWS exchanges it for role credentials that last only for the job. GitHub stores no AWS key.

| Event | What happens | Role |
|---|---|---|
| Pull request touching Terraform | `plan`, shown in the job summary for review | `dep-github-plan`: reads the state and the settings of the managed resources; can't change anything or read the lake's data |
| Merge to `main` | `plan` again, saved; the apply job **waits for approval** in the GitHub environment `aws`, then applies exactly that plan | `dep-github-apply`: only jobs in the `aws` environment can assume it, and it can change only the resources `envs/aws` manages |

The roles and the OIDC provider live in `envs/aws-bootstrap` (`github_ci.tf`), which is applied only from a laptop. CI can use them but can't widen its own permissions, since its roles aren't in the state it applies. Pull requests from forks get no OIDC token from GitHub, so they can't reach the account at all. The roles trust GitHub's **immutable subject** (`repo:<owner>@<owner_id>/<repo>@<repo_id>:…`), which repositories created after July 15, 2026 use. A different repository that later takes the same name can't match, because its numeric IDs differ.

One-time setup:

1. `make aws-bootstrap`: adds the OIDC provider and the two roles (review the plan, type `yes`).
2. In GitHub, **Settings → Environments → New environment** `aws`, with yourself under **Required reviewers**.
3. **Settings → Secrets and variables → Actions → Variables**: `AWS_ACCOUNT_ID` = your 12-digit account ID. It identifies the account but grants nothing on its own.

Until `AWS_ACCOUNT_ID` is set, the workflow's jobs are skipped.

### The pipeline on AWS

With `ON_AWS=1`, the same targets read and write the real lake and state table:

```bash
make ingest ON_AWS=1     # store and clickstream into s3://retail-lake-<account>-us-east-2
make transform ON_AWS=1  # dbt reads bronze from S3 and builds silver and gold
```

The source store (Postgres) and the dbt warehouse (DuckDB) stay on your machine; only the lake and the watermarks move to AWS. The make targets load the CLI login's temporary keys into each command's environment without printing them, and boto3 and DuckDB read them from there. The keys are short-lived and are not refreshed during a run: if a long run stops with an expired-token error, run `make aws-login` and start it again. Extraction resumes from the last saved watermarks.

### Querying gold with Athena

```bash
make publish ON_AWS=1       # silver and gold tables to s3://…/<layer>/<table>/ as Parquet, registered in Glue
make athena-check ON_AWS=1  # the reconciliation totals, computed by Athena
```

`make publish` copies every table in the warehouse's `silver` and `gold` schemas to the lake and creates or updates its table in the `retail_lake` Glue catalog, with the columns read from the warehouse each time. It also registers the **raw and bronze** layers: `raw_<table>` (JSON Lines, all text) and `bronze_<table>` (typed Parquet) for each store table, plus `raw_clickstream` and `bronze_clickstream`. They're partitioned by run, with one partition per **finished** run, so files from a crashed run never show up in Athena. Every layer can then be queried in the same catalog. A column added to a dbt model therefore reaches Athena on the next publish. Terraform owns the catalog database and the Athena workgroup; the tables follow the dbt models, so the pipeline owns them.

The `retail` workgroup controls cost: every query's results go to `retail-athena-results-<account>-us-east-2` and expire after 7 days, and Athena cancels any query that would scan more than 1 GB, about half a US cent. Users can't override these settings. Gold is a few MB, so a full scan of every table is far below the limit.

`make athena-check` should print the same GMV, net revenue, order count, on-time share and session count as the warehouse. In the console, open Athena, choose the `retail` workgroup and the `retail_lake` database, and query any gold table.

The state lock is a file next to the state (`use_lockfile`), so no DynamoDB lock table is needed. The AWS CLI itself comes from `make tools`, pinned and signature-checked like the other tools, and is installed inside the repository.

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
