# Data Engineering Portfolio

End-to-end data engineering projects that turn messy, realistic data into trusted business insights, across retail, payments, SaaS, streaming and manufacturing.

Each project starts from a business problem, not a tool. A shared simulator generates realistic source data, including the problems real sources have (late, duplicated, dropped and incomplete records, and a schema change mid-stream), and records what *really* happened. Every pipeline is then tested against that truth.

## Projects

| # | Project | Market | Business problem | Status |
|---|---|---|---|---|
| 01 | [Retail e-commerce](scenarios/01-retail-ecommerce/) | Retail / e-commerce | Trusted daily revenue and delivery metrics while orders keep changing after purchase | Built locally and on AWS ([case study](scenarios/01-retail-ecommerce/README.md#on-aws-case-study)), with Terraform applied from CI |
| 02 | [Payments settlement](scenarios/02-payments-settlement/) | Payments / financial services | Reconcile every sale to a payout; catch fee leakage and chargebacks | Planned |
| 03 | [SaaS revenue](scenarios/03-saas-revenue/) | B2B software | Recurring revenue movements and how long it takes to earn back acquisition cost | Planned |
| 04 | [Streaming engagement](scenarios/04-streaming-engagement/) | Streaming media | Spot falling engagement before subscribers cancel | Planned |
| 05 | [Manufacturing downtime](scenarios/05-manufacturing-downtime/) | Manufacturing | Detect degrading machines before unplanned stops | Planned |

Each project adds one new skill on top of the shared foundation, so they're best read in order.

## Project 01 at a glance

A Postgres store replays 90 days of real Olist orders, one simulated day at a time, while a simulator sends web events with realistic faults. The pipeline turns both into a star schema and dashboards, locally and on AWS, from the same code.

```mermaid
flowchart LR
    store[("Postgres store<br/>Olist replay")] -- "incremental extract<br/>(watermarks)" --> raw
    web["Web events<br/>(late, duplicated,<br/>schema change)"] --> raw
    subgraph lake ["Lake: local folder or S3"]
        raw["raw<br/>JSON Lines"] --> bronze["bronze<br/>Parquet"]
        bronze -- dbt --> silver["silver<br/>latest rows"] -- dbt --> gold["gold<br/>star schema"]
    end
    gold --> query["DuckDB locally,<br/>Athena + Glue on AWS"] --> bi["Superset<br/>dashboards"]
    airflow["Airflow"] -. "runs every step" .-> lake
    terraform["Terraform from CI"] -. "creates S3, DynamoDB,<br/>Glue, Athena" .-> lake
```

[![Sales dashboard](scenarios/01-retail-ecommerce/bi/screenshots/sales.png)](scenarios/01-retail-ecommerce/bi/)
<sub>The sales dashboard in Superset, answered by Athena after the full replay. [All the dashboards](scenarios/01-retail-ecommerce/bi/).</sub>

| Result | Evidence |
|---|---|
| **Same numbers locally and on AWS** | GMV R$13,589,952.66, net revenue R$15,733,597.87, 99,402 orders, 92.0% delivered on time, 93,713 sessions: identical in the local lake, the S3 lake and the dashboards on Athena ([comparison](scenarios/01-retail-ecommerce/README.md#results-the-cloud-gives-the-same-numbers)) |
| **Tested data** | dbt builds 26 models and 2 seeds and runs 93 tests on the full dataset. All pass, with one known warning: 189 Olist orders whose milestones are out of order |
| **Tested code** | 231 Python tests, including extraction against a real Postgres, run in CI on every pull request. Airflow, Superset and Terraform each have their own end-to-end CI job |
| **Dashboards that answer** | 5 Superset dashboards; all 33 charts return data through Athena |
| **Real AWS cost** | **$0.02** from December 6 to 10, 2026 (AWS's own estimate), under a $5 budget and a 1 GB scan limit per Athena query |

## Repository layout

```
simulator/   shared, deterministic data simulator with a truth ledger and fault injection
platform/    shared infrastructure and code: dataplat (the Python every domain runs on), orchestration, Terraform modules
scenarios/   one self-contained project per business case
docs/        case-study template for the portfolio website (not published yet)
```

## How the projects are built

- **Business first:** every project states who pays, what problem costs money today, and which metrics show it's solved.
- **Reproducible data:** the same seed produces the same data everywhere, so results can be checked and compared.
- **Tested against the truth:** pipelines are verified against what the simulator knows really happened, including every injected fault.
- **Built locally, run in the cloud:** every project is developed and tested free on a laptop and in CI, then runs on AWS with no stored keys, no open ports and a budget, and can be paused.

## How this was built: AI-assisted, human-directed

I built this portfolio with [Claude](https://claude.com) as an AI pair programmer, on purpose: working this way is part of what I want to show as a data and AI engineer. The AI proposed design options and wrote most of the code, tests and documentation. I owned the direction, the decisions and the verification.

**What I decided**

- **The problem and the scope.** I started from a real job description in retail e-commerce, then widened it into five scenarios in different markets, so the portfolio covers different data engineering approaches (batch, files, APIs, streaming, IoT) and not just one ETL.
- **The constraints.** Local first and free to run, with an AWS emulator for development, then a time-boxed window on a real AWS account. No access keys, and no data resources created by hand: Terraform creates the storage, catalog and query engine, and people sign in with `aws login`. Only the account guards (MFA and a budget) were set up by hand.
- **The simulation.** A 90-day daily replay on top of the real Olist dataset, so the pipelines and dashboards run every day as if the data were live. I chose to keep Olist's real dates instead of building a holiday calendar.
- **The business definitions.** Report both GMV (demand) and net revenue (what the business keeps), each clearly defined, instead of picking one.
- **The ownership boundaries.** The store database isn't partitioned, because operational databases belong to the application team, not to data engineering.
- **The cloud choices.** For each AWS piece I asked what it adds and what it costs, then chose:
  - Superset on Athena over Amazon Quick, after seeing that Quick's dashboards cost about $290 a month on this account.
  - No Redshift, written up as a design note with the signals that would justify it, instead of a demo that shows a tool without a need for it.
  - Plans saved and applied as reviewed, the way an infrastructure team works.
  - GitHub secret scanning and push protection turned on before any infrastructure was created on AWS.
- **The next questions.** Asking where voucher money comes from led to an analysis of the real data (most vouchers look like customer compensation, not campaigns) and to voucher spend in the gold layer. Asking which order metrics were missing added who caused a late delivery (seller or carrier), promise accuracy and distance.

**What I verified**

- I reviewed and merged every pull request myself.
- I ran each step on my own machine against the full real dataset, and that's where real problems surfaced:
  - Olist's orders almost stop in September 2018, which would have left the last weeks of the replay empty. The replay now ends at the last busy day.
  - The silver layer failed its relationship tests on real data: items and payments without their orders. The cause was each table cutting its extraction at a slightly different moment. The fix was one shared cutoff per run, and later one database snapshot for all tables, so a commit landing between two table reads can't split an order either.
  - Setup failed on my Mac (wrong Python version, a missing Kaggle dependency). Both are now fixed in the repository, so `make setup` works on a clean machine.
- I set up and secured the AWS account myself (MFA, budget) and ran every cloud step from my own terminal. That's where the cloud problems surfaced:
  - The new AWS sign-up has no root user, so the usual setup advice didn't apply. Access was redesigned around `aws login`.
  - The AWS CLI installer for macOS failed its signature check, because Amazon signs it under a different company name. The check now uses Amazon's Apple team ID.
  - The dashboards couldn't sign in to Athena until a missing AWS library was added to the Superset image.
  - I checked the cloud results against the local ones: GMV, net revenue, orders, on-time rate and sessions match to the cent, and all 33 dashboard charts run on Athena.

Commits made with the AI's help say so in their `Co-Authored-By` line.

## Getting started

Requires [uv](https://docs.astral.sh/uv/) (on macOS: `brew install uv`) and `make`. You don't need to install Python yourself: `make setup` uses the version pinned in `.python-version` and uv downloads it if it's missing.

```bash
make setup   # create .venv with the pinned Python and install dev tools
make lint    # check code style
make test    # run the tests
```

## Data and licensing

Code is released under the [MIT License](LICENSE). Public datasets used by individual projects are **not** stored in this repository; each project explains how to download them and under which license they're published. All other data is synthetic.
