# 02 · Payments settlement: design note

**Status:** proposal for review. Nothing is built yet. The four open questions at the end are decisions to take before any code.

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

| Source | What it is | How it arrives | New for this portfolio |
|---|---|---|---|
| **Merchant ledger** | Every card payment the store took: order, brand, installments, amount | Scenario 01's published `silver_payments` and `silver_orders` (see question 1) | Consuming another domain's data product through a contract, instead of re-extracting it |
| **Processor settlement files** | One file per day: each installment scheduled, paid, charged back or adjusted, with its fee | Dropped in an S3 inbox, like an SFTP delivery | **File ingestion:** fixed-width layout with header, details and trailer; control totals; layout versions |
| **Bank statement** | Net credits per settlement date and brand | One daily CSV in the same inbox | Many-to-one matching: hundreds of installments to one credit |
| **Fee contract** | MDR per brand and installment band, with effective dates | A dbt seed, versioned (SCD2) | Checking money against a contract that changes over time |

## What the simulator injects

**Truth:** for each sale, the simulator works out what should happen (installment dates, contract fee, payout). The ledger records it, then faults are applied to what gets delivered.

**File faults:** these move desim's planned "file-level problems" out of the backlog.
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
   - Move anything that fails to a quarantine, with the reason.
2. **Expected installments:** from the merchant ledger and the contract, one row per installment that *should* be paid, with its due date and expected net amount, kept in integer cents.
3. **Three matches, each with an explicit status:**
   - **Sale ↔ processor installment:** by authorization code and installment number, with the amount exact to the cent.
   - **Processor payouts ↔ bank credit:** by settlement date and brand, where the sum must equal the credit.
   - **Charged fee ↔ contract fee** at the sale date.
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
5. **Tested against the truth:** every injected fault and business problem must end in the right status. The tests check this against the simulator's ledger, as in scenario 01.

**Gold:** `fact_expected_installment` (one row per installment, with its status), `fact_bank_credit`, `agg_daily_reconciliation`, `fee_leakage`, `chargebacks`.

## What it reuses and what it adds

| Reused as is | Extended | New |
|---|---|---|
| Lake layers and the `ObjectStore` (local folder or S3) | desim: file faults and a file sink | Inbox, quarantine and file manifests with control totals |
| dbt on DuckDB, publish to Glue and Athena | `data_ops`: `payments_executions`, `payments_step_details` (the database was made for this) | Fixed-width parser with versioned layouts |
| Terraform modules, CI plan and apply, cost guards | Airflow: a missing file becomes an alert, not a silent gap | Reconciliation model and exception statuses |
| Superset dashboards as code | | |

## Scope

**In:**
- one merchant (the marketplace);
- credit and debit cards;
- boleto as a simple bank credit;
- 90 days, replayed daily like scenario 01.

**Out of v1:**
- split payouts to sellers;
- receivables anticipation;
- real card data (tokens only, nothing PCI);
- an actual SFTP server (an S3 inbox stands in for it);
- streaming.

## Milestones

1. Simulator: processor and bank files with truth and faults.
2. Ingestion: inbox, control totals, quarantine, bronze.
3. Silver and gold: reconciliation, tested against the truth.
4. Airflow DAG with a missing-file alert, and `data_ops` monitoring.
5. Dashboards: reconciliation, fee leakage, chargebacks.
6. One time-boxed AWS run, with results compared to local, as in scenario 01.

## Open questions

1. **Merchant ledger:**
   - *Recommended:* consume scenario 01's published silver tables, as one team's data product used by another.
   - *Alternative:* build 02's own copy from Olist, which keeps the scenario independent but repeats work.
2. **Settlement file format:**
   - *Recommended:* fixed-width with header, details and trailer, the way Brazilian card processors deliver their statements. It's harder and more realistic.
   - *Alternative:* plain CSV.
3. **Currency and dates:** keep reais and Olist's real dates, consistent with scenario 01? Recommended: yes.
4. **Seller split payouts:** leave them for a later version? Recommended: yes. They double the matching logic without adding a new skill.
