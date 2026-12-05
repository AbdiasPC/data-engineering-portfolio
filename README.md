# Data Engineering Portfolio

End-to-end data engineering projects that turn messy, realistic data into trusted business insights, across retail, payments, SaaS, streaming and manufacturing.

Each project starts from a business problem, not a tool. A shared simulator generates realistic source data, including the problems real sources have (late data, duplicates, schema changes, failing APIs), and records what *really* happened. Every pipeline is then tested against that truth.

## Projects

| # | Project | Market | Business problem | Status |
|---|---|---|---|---|
| 01 | [Retail e-commerce](scenarios/01-retail-ecommerce/) | Retail / e-commerce | Trusted daily revenue, margin and delivery metrics while orders keep changing after purchase | In progress |
| 02 | [Payments settlement](scenarios/02-payments-settlement/) | Payments / financial services | Reconcile every sale to a payout; catch fee leakage and chargebacks | Planned |
| 03 | [SaaS revenue](scenarios/03-saas-revenue/) | B2B software | Recurring revenue movements and how long it takes to earn back acquisition cost | Planned |
| 04 | [Streaming engagement](scenarios/04-streaming-engagement/) | Streaming media | Spot falling engagement before subscribers cancel | Planned |
| 05 | [Manufacturing downtime](scenarios/05-manufacturing-downtime/) | Manufacturing | Detect degrading machines before unplanned stops | Planned |

Each project adds one new skill on top of the shared foundation, so they're best read in order.

## Repository layout

```
simulator/   shared, deterministic data simulator with a truth ledger and fault injection
platform/    shared infrastructure: local AWS emulator, orchestration, Terraform modules
scenarios/   one self-contained project per business case
docs/        source for the portfolio website
```

## How the projects are built

- **Business first:** every project states who pays, what problem costs money today, and which metrics show it's solved.
- **Reproducible data:** the same seed produces the same data everywhere, so results can be checked and compared.
- **Tested against the truth:** pipelines are verified against what the simulator knows really happened, including every injected fault.
- **Local first, cloud validated:** projects run free on a laptop and in CI; cloud runs are time-boxed and their costs reported.

## Getting started

Requires [uv](https://docs.astral.sh/uv/) (on macOS: `brew install uv`) and `make`. You don't need to install Python yourself: `make setup` uses the version pinned in `.python-version` and uv downloads it if it's missing.

```bash
make setup   # create .venv with the pinned Python and install dev tools
make lint    # check code style
make test    # run the tests
```

## Data and licensing

Code is released under the [MIT License](LICENSE). Public datasets used by individual projects are **not** stored in this repository; each project explains how to download them and under which license they're published. All other data is synthetic.
