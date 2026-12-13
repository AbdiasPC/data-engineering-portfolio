# 02 · Payments settlement: design

**Status:** design for review. Nothing is built yet. The [decisions](#decisions) are settled; the [execution plan](#execution-plan) is the order of the work, one pull request per milestone.

**One data team, one platform.** Scenario 02 is the same team's second domain, not a second project. It runs on scenario 01's VM, Airflow, Superset, lake, catalog, monitoring, alerts and CI, and reads the retail domain's published data instead of extracting the store again. It builds only what scenario 01 doesn't have: the card processor's settlement files, the bank statement and the fee contract, and the reconciliation between them.

## The problem, in money

The marketplace from scenario 01 takes most of its sales by card: in Olist, 76,795 of 103,886 payments (74%) are credit card, worth about R$12.5M, often in up to 24 installments. The card processor doesn't pay that out as it was sold:

- **Each installment is paid separately:** a 10-installment sale arrives as 10 payouts, about 30 days apart.
- **The processor keeps a fee (MDR) on each one:** the rate depends on card brand and installment band.
- **Chargebacks and refunds are taken back later**, out of future payouts.
- **The bank credits one net amount per day and brand**, not one per sale.

Finance needs to answer, every morning:

- Was every sale paid out?
- Was any fee above contract?
- How much money is still owed, and how late is it?

**Who pays:** the merchant pays the processor. **Key metrics:**
- unreconciled amount by age;
- match rate;
- fee leakage against contract (R$);
- chargeback rate;
- days to settle against the contract.

## The sources

| Source | What it is | How it arrives | Covered by scenario 01? |
|---|---|---|---|
| **Merchant sales** | Every card payment the store took: order, payment sequence, type, installments, amount | Retail's published `silver_payments` and `silver_orders` in the lake, under a data contract | **Yes.** Reused, not re-extracted |
| **Processor settlement files** | One file per day: each installment scheduled, paid, charged back or adjusted, with its fee | Dropped in an S3 inbox, like an SFTP delivery | No. New ingestion process |
| **Bank statement** | Net credits per settlement date and brand | One daily CSV in the same inbox | No. New ingestion process |
| **Fee contract** | MDR per brand and installment band, with effective dates | A dbt seed, versioned (SCD2) | No. New reference data |

Olist has no card brand, authorization code or processor reference. The simulator adds them, deterministically from each payment's key, on the processor's side only. The processor file carries the merchant's reference for the sale (`order_id` and `payment_seq`), as real acquirer files carry the merchant's order number, and that reference is the matching key.

## Architecture

```mermaid
flowchart LR
  subgraph retail["Retail domain (scenario 01, unchanged)"]
    store[(Store DB<br/>RDS)] --> rpipe[retail_daily] --> rsilver[silver_payments<br/>silver_orders]
    rpipe --> rledger[[Truth ledger: retail]]
  end
  subgraph payments["Payments domain (scenario 02)"]
    sim[Processor and bank<br/>simulator] --> inbox[/S3 inbox/]
    inbox --> land[Land: control totals,<br/>dedupe, quarantine] --> bronze[bronze/processor<br/>bronze/bank]
    bronze --> dbt[dbt: silver, gold<br/>reconciliation]
    seed[Fee contract<br/>seed, SCD2] --> dbt
    dbt --> gold[gold: expected installments,<br/>statuses, fee leakage]
    sim --> pledger[[Truth ledger: payments]]
  end
  rledger -->|what was really sold| sim
  rsilver -->|data contract| dbt
  gold --> athena[Glue payments_lake<br/>Athena workgroup payments] --> superset[Superset dashboards]
  land & dbt --> ops[(data_ops: payments_*)] --> superset
```

**Two sources of truth, on purpose.** The processor simulator settles what the retail ledger says was really sold. The reconciliation compares that with what the retail pipeline published. So a sale the retail pipeline lost shows up in payments as `unexpected` (the processor paid a sale we don't have), and the two domains check each other.

### How a day runs

Each retail run applies one simulated day and publishes silver. That publish is an Airflow **asset**; `payments_daily` runs when it changes, for the same simulated day:

```
deliver_files ─▶ land_files ─▶ load_bronze ─▶ build_warehouse ─▶ check_quality ─▶ publish
                                                    (after all of them) ─▶ monitor ─▶ fail_if_a_task_failed ─▶ heartbeat
```

| Task | What it does | New or reused |
|---|---|---|
| `deliver_files` | The simulator writes the day's processor file and bank statement into the inbox, with that day's faults; records the truth | New (desim file sink) |
| `land_files` | Checks each file before parsing: trailer count and sum, sequence number, checksum, encoding. Accepts, skips a re-send, supersedes with a correction, or quarantines with the reason. Registers every file in `etl_control` | New, on reused state store |
| `load_bronze` | Parses accepted files with the layout version they declare, into bronze Parquet | New parser; reused bronze writer |
| `build_warehouse` | `dbt build` of the payments project: silver, gold and their tests. Reads retail silver from the lake as a source | Reused pattern, new models |
| `check_quality` | Freshness, reconciliation with the payments ledger, and **file completeness**: a missing day's file is an error, so it alerts instead of leaving a silent gap | Reused framework, new checks |
| `publish`, `monitor`, `fail_if_a_task_failed`, `heartbeat` | As in retail, with `project = 'payments'` | Reused as is |

**Catching up.** `payments_daily` processes the next retail ledger day it hasn't settled, so on first deploy it catches up with the days retail already replayed, one per run, then follows.

### What it reuses, extends and adds

| Layer | Reused as is | Extended | New |
|---|---|---|---|
| **Runtime** | EC2 VM, Docker Compose, Airflow, Superset, RDS (retail's store only), `make vm-*` access | Airflow image includes the payments code and dbt project | `payments_daily` DAG |
| **Storage** | Lake bucket and its zones, `ObjectStore` (local folder or S3), `etl_control` table | Lifecycle rule for quarantine (expires after 90 days) | `inbox/` and `quarantine/` zones; file registry items in `etl_control` |
| **Catalog and SQL** | Glue, publish to Parquet and catalog | | Glue database `payments_lake`; Athena workgroup `payments`, with its own scan limit, so costs show per domain |
| **Transform** | dbt on DuckDB, the build-test-publish order | Retail's `silver_payments` and `silver_orders` get an enforced dbt contract | Payments dbt project, own warehouse file (`payments.duckdb`, so the two builds never wait on one DuckDB writer) |
| **Simulator** | desim clock, seeding, ledger, fault injector | File sink and file-level faults (the "planned" row of desim's roadmap) | Payments scenario: card attributes, installment schedule, fees, chargebacks, bank netting |
| **Monitoring** | `data_ops` database, steps, executions, test results | Costs become platform-wide (`platform_costs`), Athena split by workgroup | `payments_executions`, `payments_step_details`, `payments_test_results` |
| **Alerts** | SNS topic, failed-run email, quiet-pipeline alarm | Heartbeat per domain (a dimension on the metric) | Missing-file alert |
| **BI** | Superset, dashboards-as-code generator | Operations dashboard gets a domain filter | Reconciliation, fee leakage and chargeback dashboards |
| **Infra and CI** | Terraform modules, plan on PR, apply on merge, OIDC | Runtime role: `payments_lake` tables and the `payments` workgroup | |

### Shared code becomes a platform package

Today the reusable code lives inside the `retail` package: lake and state stores, monitoring, quality, alerts, costs, catalog and publish, AWS credentials, Athena, and the BI generator (about 2,700 lines). If payments imported `retail`, one domain would depend on the other's internals. So the first milestone moves them into a shared package, `dataplat`, with no change in behaviour, and both domains import from it. Domain code (replay, extraction, the payments simulator, parsers) stays in its domain.

## What the simulator injects

**Truth:** for each card sale in the retail ledger, the simulator works out what should happen: installment dates, contract fee, net payout. The payments ledger records it, then faults are applied to what gets delivered.

**File faults** (generic, in desim, so later scenarios reuse them):
- A file never arrives.
- A file is sent twice.
- A corrected file replaces one already sent.
- A file arrives truncated (the trailer doesn't match).
- Mid-window, a new layout version adds a field.
- A file comes in Latin-1 instead of UTF-8.

**Business problems** (what reconciliation must catch):
- A fee charged at the wrong band.
- A settled installment that never reaches the bank.
- A chargeback with no matching sale.
- A payout credited twice.
- Installment cents split differently from the contract rule.

## How reconciliation works

1. **Land and check each file** before parsing a single row:
   - Accept it only if the trailer's count and sum match its details.
   - Identify it by sequence number and checksum: a re-sent file is skipped, and a corrected one supersedes the earlier one.
   - Move anything that fails to quarantine, with the reason.
2. **Expected installments:** from retail's sales and the contract, one row per installment that *should* be paid, with its due date and expected net amount, kept in integer cents.
3. **Three matches, each with an explicit status:**
   - **Sale ↔ processor installment:** by merchant reference (`order_id`, `payment_seq`) and installment number, with the amount exact to the cent.
   - **Processor payouts ↔ bank credit:** by settlement date and brand, where the sum must equal the credit.
   - **Charged fee ↔ contract fee** in effect on the sale date.
4. **Status per expected installment:**
   - `settled`;
   - `pending` (not due yet);
   - `late`;
   - `missing`;
   - `amount_mismatch`;
   - `fee_above_contract`;
   - `charged_back`;
   - `unexpected`, for processor rows with no sale.

   Late and missing amounts go into aging buckets: 1–7, 8–30 and over 30 days.
5. **Tested against the truth:** every injected fault and business problem must end in the right status. The tests check this against the payments ledger, as scenario 01's do.

**Gold:** `fact_expected_installment` (one row per installment, with its status), `fact_bank_credit`, `agg_daily_reconciliation`, `fee_leakage`, `chargebacks`.

## Scope

**In:**
- one merchant (the marketplace);
- credit and debit cards;
- boleto as a simple bank credit;
- card sales from the start of the retail replay. Earlier sales are treated as settled (opening balance), so the window has no inherited debt;
- runs every day on AWS, alongside retail.

**Out of v1:**
- split payouts to sellers;
- receivables anticipation;
- real card data (tokens only, nothing PCI);
- an actual SFTP server (the S3 inbox stands in for it);
- streaming.

## Decisions

| # | Question | Decision |
|---|---|---|
| 1 | Where do merchant sales come from? | **Retail's published silver**, under a data contract. One team, one copy of the sales |
| 2 | Settlement file format | **Fixed-width**, with header, details and trailer, and versioned layouts, the way Brazilian card processors deliver statements |
| 3 | Currency and dates | **Reais, on retail's simulated calendar**, so every payment reconciles to a retail sale with no conversion |
| 4 | Seller split payouts | **Later version.** They double the matching logic without adding a new skill |
| 5 | Shared code | A **`dataplat` package** both domains import, not payments importing `retail` |
| 6 | Warehouse | **Own DuckDB file**: retail and payments build on their own schedules without waiting on each other |
| 7 | Trigger | **Airflow asset** on retail's publish, not a clock: payments runs when its input has changed |
| 8 | AWS run | **Continuous**, like retail, on the same VM; not a time-boxed window |

Decisions 2 to 4 were the recommended answers; they're cheap to change before milestone 2.

## Execution plan

One pull request per milestone, each merged and running before the next starts. Retail keeps running throughout; every milestone ends with retail's numbers unchanged.

| # | Milestone | Delivers | Done when |
|---|---|---|---|
| **M0** | Platform package | Shared code moves from `retail` to `dataplat`; costs become `platform_costs`; enforced dbt contract on retail's `silver_payments` and `silver_orders` | All tests pass, the VM runs retail as before, and changing a contracted column fails retail's CI |
| **M1** | Simulator | desim file sink and the six file faults; payments scenario with card attributes, installment schedule, contract fees, chargebacks and bank netting; payments truth ledger | Generated files and ledger agree, and every fault is reproducible from a seed |
| **M2** | Ingestion | Inbox, landing checks, file registry, quarantine, fixed-width parser with versioned layouts, bronze | Each file fault ends where it should: accepted, skipped, superseded or quarantined with its reason |
| **M3** | Reconciliation | Payments dbt project: silver, fee contract seed, gold reconciliation, statuses and aging | Every injected business problem ends in the right status, checked against the ledger |
| **M4** | Orchestration | `payments_daily` on retail's asset, quality checks with file completeness, `data_ops` monitoring, alerts | One simulated day runs end to end in CI's Compose stack, and a missing file fails the run and alerts |
| **M5** | AWS | Terraform: `payments_lake`, the `payments` workgroup, the runtime role; deploy; catch up with retail's days | The DAG runs every hour on the VM, and Athena's totals equal the local build's |
| **M6** | Dashboards | Reconciliation, fee leakage and chargebacks in Superset; domain filter on operations; README case study | Every chart renders in CI's browser check, and the headline numbers match the ledger |

**Cost:** the VM, database and Superset are already paid for. Payments adds a few MB of S3, cents of Athena and a few hundred DynamoDB writes a day: well under $1 a month, inside the $90 budget.

**Risks:**
- *M0 touches running code.* Mitigated by moving without changing behaviour, the existing 213 tests, and a VM run compared with the one before.
- *The VM's memory.* Retail and payments builds can overlap. Payments' build is small, and the asset trigger runs it after retail's publish, not alongside its build; checked in M5 on CloudWatch.
- *Installments outlive the window.* A sale near the end has installments due after it, which stay `pending`. That's correct, and the dashboards say so.
