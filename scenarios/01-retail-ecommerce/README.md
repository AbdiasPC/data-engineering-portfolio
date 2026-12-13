# 01 · Retail e-commerce

**Market:** retail / e-commerce
**Status:** pipeline, dashboards, the AWS window and CI against AWS done. The [AWS case study](#on-aws-case-study) has the results and the design decisions.

## Business problem

Orders keep changing after purchase: they're approved, shipped, delivered, canceled or reviewed days later. Leadership can't trust daily revenue and delivery numbers, and the commercial team rebuilds reports by hand. The goal is trusted revenue, customer and delivery metrics every morning.

**Who pays:** the shopper. **Key metrics:** revenue (GMV and net revenue) by category, average order value, repeat-purchase rate, on-time delivery, conversion by channel.

## Data

- Transactional database (orders, items, payments, products, customers, sellers), replayed day by day from a public e-commerce dataset
- Website clickstream, generated so it reconciles with real orders

## Architecture

Every layer lives in one lake, a folder locally or an S3 bucket on AWS:

| Layer | Path | What it holds | Written by |
|---|---|---|---|
| **raw** | `raw/rds/<table>/…`, `raw/clickstream/dt=…/hour=…/` | Untouched landings: store extracts and web events as gzipped JSON Lines, each run with a manifest. Kept 60 days on AWS | `extract`, `replay` |
| **bronze** | `bronze/rds/<table>/…`, `bronze/clickstream/dt=…/` | The same data typed as Parquet, with run metadata; append-only. Rebuildable from raw without touching the store | `load-bronze`, `compact` |
| **silver** | `silver/<table>/<table>.parquet` | Latest version of each row, deduplicated events and sessions | dbt, then `publish` |
| **gold** | `gold/<table>/<table>.parquet` | Star schema and BI tables | dbt, then `publish` |

```
                    VM retail-runtime (EC2, Docker Compose)              AWS services (us-east-2)
 RDS Postgres store ─▶ extract ─────────────────────────────────▶ S3 raw/rds/ (JSON Lines)     watermarks in DynamoDB
 web events         ─▶ replay ──────────────────────────────────▶ S3 raw/clickstream/
                       load-bronze, compact  ◀── raw ── ▶ bronze ▶ S3 bronze/ (Parquet)
                       dbt on DuckDB: silver, gold  ◀──────────── reads bronze over S3
                              └── publish ──────────────────────▶ S3 silver/, gold/ (Parquet) + Glue catalog
                       Superset dashboards ──── SQL ────────────▶ Athena (workgroup with a scan limit)
                       Airflow runs every step above, every hour
```

dbt computes silver and gold in a DuckDB file that is rebuilt from bronze on every run, so the lake is the source of truth: losing the VM loses no data. The same code also runs on a folder lake, on a laptop and in CI. On AWS, every layer is registered in the Glue catalog, so Athena can query raw, bronze, silver and gold. Raw and bronze tables get one partition per finished run. All AWS resources come from Terraform (only the account's MFA and budget were set up by hand); the [runtime](../../platform/runtime/) on the VM runs Airflow and Superset.

## Progress

| Step | What it does | Status |
|---|---|---|
| Olist loader (`olist.py`) | Reads and types the eight Olist files; fails loudly on missing files or columns | Done |
| Date shift and status timeline (`timeline.py`) | Moves Olist forward by whole weeks; rebuilds each order's status history and the store as of any moment | Done |
| Store schema (`sql/schema.sql`) | Postgres tables with soft deletes, `updated_at` triggers for incremental extraction, status history, simulation state | Done |
| Backfill (`backfill.py`) | Loads everything before the last 90 days, exactly as the store looked then | Done |
| Daily replay (`replay.py`) | New orders, status changes, reviews and price changes, day by day, recorded in the truth ledger | Done |
| Clickstream (`clickstream.py`) | Web sessions around the real orders, so the funnel reconciles with sales | Done |
| Store extraction (`extract.py`) | Incremental extraction of every store table into bronze Parquet, with watermarks, locks and manifests | Done |
| Clickstream compaction (`compact.py`) | Raw JSON events into one typed Parquet file per arrival day, with quarantine for bad lines | Done |
| Silver layer (`dbt/models/silver`) | dbt on DuckDB: latest version of every store row, deduplicated events, sessions | Done |
| Gold layer (`dbt/models/gold`) | Star schema: facts, dimensions, SCD2 products, delivery snapshot, daily aggregates for BI | Done |
| Orchestration ([`platform/airflow`](../../platform/airflow/), [`platform/runtime`](../../platform/runtime/)) | Airflow on Docker Compose, on an AWS VM, runs the daily pipeline every hour, one simulated day per run; CI runs the same stack | Done |
| Local AWS (Floci) and Terraform ([`platform/terraform`](../../platform/terraform/)) | Lake and extraction state on emulated S3 and DynamoDB, created by Terraform; the pipeline runs on them with `FLOCI=1` | Done |
| BI prototype ([`bi/`](bi/)) | Five Superset dashboards on gold, and a sixth on the pipeline itself, generated from a shared measures file that also holds the QuickSight formulas | Done |
| Operations monitor (`ops.py`, [below](#data-operations-monitor)) | Every hop between layers recorded as a step; rolled up into one row per execution and table, with failures failing the run. In the lake and the Glue catalog | Done |
| Data quality and costs (`quality.py`, `costs.py`, [below](#data-quality-checks)) | Every dbt test, gold freshness and a reconciliation with the truth ledger, recorded per run; the daily AWS bill by service; a Superset dashboard on all of it | Done |
| Cloud window ([case study](#on-aws-case-study)) | The lake, state, catalog and Athena on real AWS, built by Terraform; the dashboards run on Athena and match local to the cent. Redshift and Amazon Quick were evaluated and left out, with the reasons | Done |
| CI against AWS | Terraform plan on every pull request and apply on merge, signed in through OIDC (no stored keys) | Done |

## Run it locally

Requires [uv](https://docs.astral.sh/uv/), Docker and a [Kaggle API token](https://www.kaggle.com/docs/api) saved in `~/.kaggle/access_token` (or set as `KAGGLE_API_TOKEN`).

```bash
make setup           # Python environment (pinned Python, via uv)
make data-download   # Olist dataset into data/olist (not committed)
make db-up           # local Postgres 16 container
make backfill        # reset store and ledger, load history; the last 90 days are kept for the replay
make replay DAYS=30  # replay the next 30 simulated days, store and clickstream (run again to continue)
make ingest          # land store changes in raw, load them into bronze, compact the web events
make transform       # build and test silver and gold with dbt (data/warehouse/retail.duckdb)
make test-db         # all tests, including the Postgres ones
```

### About the data

The [Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) holds about 100,000 real, anonymized orders from 2016 to 2018. It is downloaded, never stored in this repository; check its license on Kaggle before reuse. Tests use a tiny synthetic dataset with the same files, columns and quirks.

### Timeline rules

Olist only records each order's final status and a few milestone timestamps, so the status history is rebuilt with these rules:

- `created` at purchase; `approved`, `shipped` and `delivered` at their recorded timestamps.
- Orders that end canceled, unavailable, invoiced or processing reach that status one day after their last known milestone (an assumption; Olist has no timestamp for it).
- Milestones recorded out of order in the source are moved forward, so a status never goes back in time.
- A product's starting list price is the median price it sold for.
- The replay window ends at Olist's **last busy day**, not its last order. Olist has over 6,000 orders a month through August 2018, then only 16 in September and 4 in October. A day counts as busy with at least 10% of the median daily orders; the stragglers after the last busy day are never replayed.

### How the replay works

Each simulated day, in one database transaction:

1. The day's truth is worked out from Olist: new orders (with customers, items and payments), status changes of existing orders, reviews written that day, and a few seeded product price changes.
2. The truth is recorded in the ledger (`data/ledger/retail/day=YYYY-MM-DD/`).
3. The changes are written to the store: new rows are inserted, changed orders updated (which moves their `updated_at`), and the status history and prices updated.
4. The simulation clock advances.

If anything fails, the whole day rolls back and can simply be run again. A day can't be applied twice, and the replay stops by itself at the end of the window. Replaying in steps (`DAYS=10` three times) gives exactly the same store as one run of 30 days.

Orders placed near the end of the window keep their in-progress status: the events that would finish them fall after the last simulated day.

### The clickstream

Olist has no web events, so they're generated around the orders replayed each day and land in the lake's raw zone, `raw/clickstream/dt=YYYY-MM-DD/hour=HH/`, as gzipped JSON Lines: the layout a real event collector delivers.

- **Every order has a converting session:** landing page, a view and add-to-cart for each product bought, checkout, then a `purchase` event with the real `order_id` at the real purchase time.
- **Browsing sessions** are sized so about 2.5% of sessions convert. Views favour products that really sell; about 10% add to cart, and a quarter of those start checkout and abandon it.
- **Channels:** Google ads, organic search, direct, Facebook, email and Instagram. Email (2×) and direct (1.5×) convert better than average; paid and organic social worse (0.6×). **Devices:** 60% mobile, 35% desktop, 5% tablet.
- **Realistic problems:** about 1% of events duplicated (same `event_id`), 1% arriving one or two days late (in `hour=00` of the arrival day, file `late-from-<day>`), and 15% of sessions from a newer app sending `schema_version` 2 with an extra `app_version` field. Every duplicate and delay is recorded in the truth ledger.
- **Sampling:** `CLICKSTREAM_SCALE` (default 0.1 locally) keeps a share of *browsing* sessions only. Purchases are never sampled, so they always match orders. At full scale, a day is about 8,000 sessions and 30,000 events.

### Incremental extraction

`make extract` lands what changed in the store since the last run in the lake's raw zone, untouched, one folder per table and run; `make load-bronze` then types each landed run into bronze:

```
raw/rds/<table>/ingest_date=YYYY-MM-DD/run_id=<id>/part-0000.jsonl.gz      + _manifest.json
bronze/rds/<table>/ingest_date=YYYY-MM-DD/run_id=<id>/part-0000.parquet    + _manifest.json
```

For each table (configured in `config/tables.toml`):

1. **Lock** the table and read its watermark (`data/state/<table>.json`, or DynamoDB).
2. **Window:** rows with `updated_at` in *(watermark − 10 min, database now − 30 s]*, with **one "now" for every table of a run**, and all tables are read in **one `REPEATABLE READ` snapshot**. All tables are cut at the same moment and see the store at the same instant, so a store transaction (an order with its items, payments and status history) is never split across tables, even if it commits while the run is between two tables. The 30 s lag leaves transactions still committing out of this run. The 10 min overlap rereads a little, so a slow transaction stamped before the last watermark is still caught; the tests reproduce that bug without the overlap and show the fix.
3. **Read** in pages of 50,000 rows ordered by `updated_at` and primary key, in a read-only transaction with a 60 s timeout.
4. **Land** the rows as gzipped JSON Lines, exactly as the database returned them, then the manifest. It records the window, row count, size and each file's column types.
5. **Commit** the watermark only after the manifest exists. A crash before that leaves files without a manifest, which downstream ignores, and the next run rereads the same window.

**Raw to bronze** (`make load-bronze`) reads every landed run that bronze doesn't have yet, restores the recorded types (decimals, time zones, nulls; the tests check that bronze equals the store's own rows), adds `_run_id`, `_extracted_at`, `_wm_from`, `_wm_to` and `_op` (`D` for soft-deleted rows), and writes Parquet (zstd) with its own manifest, last. It needs only the lake: delete bronze and it rebuilds from raw without touching the database (`--rebuild`).

Raw and bronze are append-only, so a row can appear more than once (overlap, reruns). The silver layer deduplicates.

Because of the lag, rows written in the last 30 seconds wait for the next run: running `make extract` straight after `make backfill` or `make replay` may report 0 rows for some tables. Nothing is lost; the next run picks them up.

The opposite can happen too: an extraction right after a replay may reread every row the replay touched in its last 10 minutes, because of the overlap. That's expected: silver keeps one version per key.

**Local or AWS, nothing to create by hand.** By default the lake and state are local folders. To use S3 and DynamoDB on Floci, the local AWS emulator, instead:

```bash
make infra-up             # Floci + Terraform: lake bucket, state table, catalog
make ingest FLOCI=1       # extraction and compaction write to emulated S3 and DynamoDB
make transform FLOCI=1    # dbt reads the lake straight from S3
```

Terraform creates the bucket and the table ([`platform/terraform`](../../platform/terraform/)); the pipeline never does. If they're missing, it stops and says to run `make infra-up`. On real AWS the same Terraform module builds them, and the pipeline runs with short-lived credentials and no access keys.

### Clickstream compaction

`make compact` (also part of `make ingest`) turns each day's raw JSON files into one typed Parquet file:

```
data/lake/bronze/clickstream/dt=YYYY-MM-DD/part-<fingerprint>.parquet
data/lake/bronze/clickstream/dt=YYYY-MM-DD/_manifest.json
```

- **Arrival days are kept:** late events stay in the day they arrived, with their original `event_ts`.
- **Duplicates are kept:** bronze records what was delivered; silver deduplicates on `event_id`.
- **Schema versions are unified:** version 1 events get an empty `app_version`.
- **Bad lines are quarantined:** invalid JSON or missing required fields go to `bronze/clickstream_rejects/`, counted in the manifest, never dropped silently.
- **Only changed days are rewritten:** raw files are write-once, so a day whose file listing matches its manifest is skipped from the listing alone, without downloading anything. When late files arrive for a day, its files are downloaded in parallel and the day is rewritten, its manifest replaced and the old Parquet file deleted. A rerun with nothing new changes nothing, and `--force` rewrites every day. Against S3 from the Dominican Republic, checking 78 days used to take about 15 minutes (downloading every file to fingerprint it); unchanged days now cost one listing each.

### Silver layer (dbt on DuckDB)

`make transform` runs `dbt build`: it builds the silver tables in a local DuckDB warehouse, `data/warehouse/retail.duckdb` (schema `silver`), and runs every data test.

| Model | What it holds |
|---|---|
| `silver_orders`, `silver_order_items`, `silver_payments`, `silver_reviews`, `silver_customers`, `silver_sellers`, `silver_products` | The latest version of each store row (newest `updated_at`, then newest extraction), soft deletes flagged as `is_deleted` |
| `silver_order_status_history` | Every status change once, without extraction duplicates |
| `silver_products_history` | Every list-price version, with `price_updated_at` in simulated time (empty for the original price) |
| `silver_clickstream_events` | One row per event: duplicates removed (keeping the first arrival), `is_late` and `copies_delivered` flags |
| `silver_sessions` | One row per visit: channel, device, events, and funnel flags (viewed, carted, checkout, purchased) |

- **Only finished runs are read:** a store extraction run counts once its manifest exists; a clickstream day only through the files its manifest lists.
- **Tests:** unique keys (including composite ones), valid statuses and event types, every item and payment belongs to an order, every purchase event is a real order (a warning, because of the extraction lag), and no order purchased twice.
- **Price history granularity:** a price changed twice between two extractions shows only its last version, a known limit of watermark extraction. Daily extraction after each replayed day keeps every change.
- **Sampling:** at `CLICKSTREAM_SCALE` below 1, silver sessions include all purchases but only a sample of browsing, so conversion rates look higher than reality.

To browse the warehouse in DBeaver, open `data/warehouse/retail.duckdb` with a DuckDB connection. DuckDB allows one writer at a time, so **disconnect in DBeaver before `make transform`**, or connect read-only.

### Gold layer (star schema)

The same `make transform` builds the gold schema: the tables a dashboard reads.

| Model | Grain | What it holds |
|---|---|---|
| `fact_order_items` | One row per item sold | Price, freight, GMV, net revenue, voucher share, list price in effect at purchase, seller-to-customer distance |
| `fact_order_fulfillment` | One row per order | Milestones; promised days and days versus the estimate; seller handling and carrier transit days; who caused a late delivery; distance; freight; payment type and installments; voucher amount; previous order; marketing channel |
| `fact_sessions` | One row per visit | Channel, device, duration, funnel flags |
| `dim_product` | One row per product **and price version** (SCD2) | `valid_from`, `valid_to`, `is_current`, category in English |
| `dim_customer` | One row per person (`customer_unique_id`) | Latest address and map point, region, first order, repeat buyer flag |
| `dim_seller`, `dim_channel`, `dim_date` | One row per seller, channel, day | Region; channel group and paid flag; calendar attributes |
| `agg_daily_sales` | Day × category × customer region × seller region | Orders, items, GMV, net revenue, freight, voucher spend (order counts don't add up across rows) |
| `agg_funnel_daily` | Day × channel × device | Sessions at each funnel step |

**Two revenue numbers, on purpose:**

- **GMV (gross merchandise value)** = item price of every order placed, before cancellations, without freight. It measures demand: what customers tried to buy.
- **Net revenue** = item price + freight, only for orders that weren't canceled or unavailable. It measures what the business actually keeps.

The gap between them is cancellations plus freight, and a dashboard that shows only one hides that story.

**No margin:** Olist has prices and freight but no product costs, so margin can't be computed without inventing a cost. Net revenue by category is the closest honest measure.

**Soft deletes:** silver keeps soft-deleted rows, flagged `is_deleted`, so the lake still shows what the store did. The gold facts leave out deleted orders, items, payments and reviews; dimensions keep deleted rows, because past sales still point to them.

**Voucher spend** is kept as its own measure, not subtracted from net revenue, because Olist doesn't say who funds its vouchers. `fact_order_fulfillment` has each order's voucher amount, its share of the payment, and the customer's previous order (late? review score?). `fact_order_items` spreads the voucher over the order's items by value, so spend can be cut by category and seller. If vouchers are a platform cost, net revenue after vouchers is `net_revenue - voucher_spend`.

A first look at the real data suggests most Olist vouchers are compensation or store credit, not campaigns: about 3.9% of orders use one; a customer's next order uses one 14.8% of the time after a 1–2 star review against 6.1% after a good one; amounts cluster at R$50 and R$100; and repeat buyers use them more than first-time buyers. Olist has no marketing channel, so voucher spend by channel can only come from the simulated clickstream.

**Delivery performance:**

- **Who made it late:** each item has a deadline for the seller to hand it to the carrier. A late delivery is the **seller's** when the order reached the carrier after that deadline, otherwise the **carrier's**. On the full Olist data that's about 27% seller and 73% carrier.
- **Promise accuracy:** `days_vs_estimate` is delivered minus promised date (negative = early), next to `promised_days`, so you can see whether the promise or the delivery is the problem.
- **Distance:** seller to customer in km, between zip-code centers. The store's `zip_codes` table holds one point per zip prefix: the median of Olist's location points inside Brazil (its location file also has a few points elsewhere in the world). It covers about 99.7% of customers and sellers.
- **Freight burden** is a ratio, so it's computed in the dashboard: total freight ÷ total item value.

Other design choices:

- **Point in time:** a sale joins the product version valid when the order was placed (`purchased_at >= valid_from and < valid_to`), so a later price change doesn't rewrite past sales. The test suite rebuilds every price timeline from the truth ledger and checks every sale against it.
- **Customers are people:** Olist creates a new `customer_id` per order, so the customer dimension uses `customer_unique_id`. Otherwise every buyer would look new and the repeat rate would be zero.
- **Aggregates store only additive measures.** Ratios (average order value, conversion rate, late-delivery rate) are computed in the dashboard from sums, never averaged twice.
- **Reference data as dbt seeds:** Brazilian states to regions, and UTM source and medium to channel groups (`dbt/seeds`, schema `reference`).
- **Tests:** keys and relationships between facts and dimensions, GMV and voucher spend reconciled with silver, no overlapping product versions and exactly one current one, aggregates that add up to the facts, and a warning for orders whose raw milestones are out of order.

### Data operations monitor

Every step that moves data between layers records what it did, and a summary rolls it up per run. Both are files in the lake under `ops/` and, on S3, tables in **`data_ops`**: a Glue database that isn't tied to this scenario, so every project in the portfolio can register its monitoring tables there. Tables are named `<project>_<table>` and every row carries its `project`, so a query can union the projects:

| Table | Grain | Use |
|---|---|---|
| `retail_executions` | One row per execution, layer, schema and table | The baseline: did this table load in this run, how many rows, how long. Status is `failed` if any step failed, `skipped` if it ran and found nothing new, otherwise `success`. Alerts start here |
| `retail_step_details` | One row per hop (extract, load_bronze, compact, dbt model, publish) | Diagnosis: where in the chain a table lost time or rows. Each row repeats its table's `layer`, `schema_name` and `table_name`, so it aggregates straight into its execution |
| `retail_test_results` | One row per check, per run and attempt | Data quality: every dbt test, the freshness of gold and the reconciliation with the ledger ([below](#data-quality-checks)) |
| `platform_costs` | One row per day, source and service | What the platform costs (the platform's, shared by every domain): the AWS bill by service, and Athena's queries and bytes scanned ([below](#costs)) |

The hops recorded, written as layer.schema.table:

| Task | From | To |
|---|---|---|
| `extract` | `source.shop.orders` | `raw.retail_lake.raw_orders` |
| `load_bronze` | `raw.retail_lake.raw_orders` | `bronze.retail_lake.bronze_orders` |
| `compact` | `raw.retail_lake.raw_clickstream` | `bronze.retail_lake.bronze_clickstream` (one step per arrival day rewritten) |
| `dbt` | the bronze tables and models it reads | `silver.silver.silver_orders`, `gold.gold.fact_order_items`, … |
| `publish` | `gold.gold.fact_order_items` | `gold.retail_lake.fact_order_items` |

- **Schema is separate from layer** because they differ: the store's tables are in `shop`, dbt's in the warehouse schemas `silver` and `gold`, and the lake's in the Athena database `retail_lake`. Each row says exactly which object it's about.
- **An execution** is one Airflow DAG run, or one `make` command (`ingest`, `transform`, `publish` each end with `make monitor`).
- **Retries count once:** a task Airflow retried counts its last attempt in `retail_executions`; `retail_step_details` keeps every attempt.
- **Nothing new is not missing:** a step that ran and found nothing to move is recorded as `skipped`, so a table that's absent from a run means the step didn't run at all.
- **Failures fail the run:** in Airflow, the `monitor` task runs after everything, even a failure, and fails if any table failed. A task killed before it could record anything still fails the run, through `fail_if_a_task_failed`.
- **Monitoring never breaks the data:** if writing a record fails, the step warns and carries on.
- **Monitoring has its own database:** analysts browsing `retail_lake` see business data only, access can be granted per database, and the data quality and cost tables sit next to these in `data_ops`.
- **History before `project` existed:** step files recorded earlier have no `project` column. Summarizing reads them as this project's, so `python -m retail.ops summarize --all --days 90 --lake … --ops-database data_ops` rewrites the older executions with `project = 'retail'`. Those old step files aren't rewritten, so in `retail_step_details` their `project` is NULL.
- **dbt tests aren't steps.** They go to their own data quality table, next.
- **The dashboard:** *Retail: data operations* in Superset shows all four tables: runs, failed loads, rows moved and rejected, time by table, checks passed and failed, and the bill. On a laptop, `make runtime-bi` copies them into the DuckDB snapshot's `data_ops` schema.

```sql
-- the last runs, table by table
SELECT execution_id, layer, schema_name, table_name, status, rows_out, duration_seconds, first_error
FROM data_ops.retail_executions
WHERE run_date >= cast(current_date - interval '1' day AS varchar)
ORDER BY started_at DESC;
```

### Data quality checks

Every check the pipeline runs lands in `retail_test_results`, with the same execution id as the steps, so a failed run shows both what broke and what it moved. Three kinds:

| Kind | Where it runs | What it checks |
|---|---|---|
| `dbt_test` | `build_warehouse` | Every dbt test of the build, with its type (`unique`, `not_null`, `relationships`, `accepted_values`, or `singular` for the SQL tests in `dbt/tests`), the column, its severity and the number of failing rows |
| `freshness` | `check_quality` | Each gold table reaches the last day the ledger has something for it: a new order (order tables), an order with items (sales tables), a web session (sessions and funnel). Not simply the last simulated day, since a day can be quiet. Order and sales tables are errors; sessions and the funnel are warnings, since web events can arrive a day late |
| `reconciliation` | `check_quality` | Gold against the truth ledger for that day: new orders, GMV (sum of item prices) and payments, to the cent |

- **Errors stop publishing.** `check_quality` runs between `build_warehouse` and `publish_silver_gold` and fails if any error-level check fails, so the lake never gets a gold that's late or disagrees with the ledger. Warnings are recorded, and the run goes on.
- **The ledger is the referee.** The simulator writes what it did to the ledger independently of the store, so reconciling against it catches anything lost or doubled between the store and gold. `tests/test_silver.py` runs the same checks on a full replay, day by day, and shows they catch a deleted order and a stalled gold.
- **Checking never breaks the data.** If recording the dbt tests fails, the task warns and carries on, like the steps.

```sql
-- what failed or warned this week
SELECT checked_day, kind, check_name, table_name, column_name, severity, status, failures, message
FROM data_ops.retail_test_results
WHERE run_date >= cast(current_date - interval '7' day AS varchar) AND status <> 'pass'
ORDER BY started_at DESC;
```

### Costs

The `platform_costs` DAG runs once a day (06:30 UTC) and writes the last three days to `platform_costs`. Three days, because AWS keeps revising its numbers for a day or two; each file for a day is overwritten.

- **AWS bill** (`source = 'cost_explorer'`): unblended cost per service from Cost Explorer, without credits and refunds, so it shows what the platform uses, not what the Free plan's credits cover. Cost Explorer charges $0.01 a request: about $0.30 a month.
- **Athena** (`source = 'athena'`): queries in the `retail` workgroup, bytes scanned and their cost ($5 per TB, at least 10 MB per query). The bill shows Athena a day late and in total; this shows it per day, straight from the queries.

### Why the store database isn't partitioned

The store belongs to the shop's application team; the data team only reads from it, with small incremental windows on an indexed `updated_at`. At this size (about 100,000 orders) partitioning Postgres would add complexity without any speed gain. Partitioning happens in the lake instead (bronze by ingestion or arrival day). At real scale, partitioning the largest source tables (such as the status history) by month would be the application team's decision.

### Two kinds of time

Business timestamps (`purchased_at`, `shipped_at`, ...) are **simulated** time. `updated_at` is **technical** time: the real moment the database changed the row. Incremental extraction uses `updated_at` as its watermark, exactly as it would against a real application database.

## On AWS: case study

The local build proved the pipeline and the numbers. This window answers a different question: does the same code run on a real AWS account, with infrastructure as code, no stored secrets and a cost close to zero, and does it give **exactly** the same numbers?

### What runs where

| Piece | AWS service | Created by |
|---|---|---|
| Data lake: raw, bronze, silver, gold | S3 (`retail-lake-<account>-us-east-2`): private, encrypted, versioned, old versions expire, raw landings expire after 60 days | Terraform |
| Extraction watermarks and run locks | DynamoDB `etl_control`: on-demand, point-in-time recovery, deletion protection | Terraform |
| Catalog | Glue database `retail_lake` | Terraform |
| Tables in the catalog | Every layer: `raw_*` and `bronze_*` per source (one partition per finished run), and 26 silver and gold tables, columns read from the data each run | The pipeline (`make publish`) |
| SQL engine | Athena workgroup `retail`: 1 GB scan limit per query, results expire after 7 days | Terraform |
| Terraform's own state | S3 bucket, versioned, with a lock file | Terraform (bootstrap, once) |
| Store database | RDS PostgreSQL 16, private, reachable from the VM only; the password is kept and rotated by RDS in Secrets Manager | Terraform |
| Orchestration | Airflow 3 on Docker Compose on an EC2 VM with no inbound port, reached through Systems Manager; credentials from the VM's role | Terraform, then `make vm-deploy` |
| Dashboards | Superset on the same VM, reading gold through Athena | `make vm-deploy` |

### Results: the cloud gives the same numbers

Every step was run on the real account and compared with the local build of the same data, after the full 90-day replay (checked again on December 11, 2026):

| Measure | Local lake (DuckDB) | Lake on S3 + DynamoDB (DuckDB) | Athena |
|---|---|---|---|
| GMV (R$) | 13,589,952.66 | 13,589,952.66 | 13,589,952.66 |
| Net revenue (R$) | 15,733,597.87 | 15,733,597.87 | 15,733,597.87 |
| Orders | 99,402 | 99,402 | 99,402 |
| On-time share | 0.9196 | 0.9196 | 0.9196 |
| Sessions | 93,713 | 93,713 | 93,713 |

The middle column is the warehouse rebuilt from the S3 lake; the last is the same totals computed by Athena from the published gold files (`make athena-check`).

- The dbt build on the S3 lake built 26 models and 2 seeds and ran 93 tests: all passed, with one known warning (189 Olist orders whose milestones are out of order).
- All 33 dashboard charts returned data through Athena (`make bi-check`).
- A query by region in the Athena console ran in about 0.6 seconds and scanned about 120 KB, because Athena reads only the Parquet columns a query needs.

### Decisions and why

**No access keys anywhere.** Humans sign in with `aws login` (the console login, with MFA), which gives the CLI short-lived credentials it refreshes for up to 12 hours. Terraform borrows them through a `credential_process` profile. The pipeline's make targets load them into each command's environment without printing them, and Superset's container uses the same session. There is no IAM user and no key to rotate or leak. GitHub secret scanning with push protection is on as a second line of defense.

**Infrastructure only through reviewed plans.**
- `make aws-plan` saves the plan to a file, and `make aws-apply` carries out exactly that file after showing it again and asking for `yes`. If anything changed in between, Terraform refuses the stale plan.
- State lives in a versioned S3 bucket with a lock file.
- The DynamoDB table has deletion protection, and destroying it takes two separate confirmations.
- A plan after the apply showed no drift.

**Who owns what.** Terraform owns infrastructure: the buckets, the table, the catalog database and the Athena workgroup. The pipeline owns the Glue *tables*, because they follow the dbt models; a new column in a model reaches Athena on the next publish without a Terraform change.

**Cost guards, not just alerts.**
- A $5 monthly budget with email alerts.
- The Athena workgroup **cancels** any query that would scan more than 1 GB (about half a US cent), and users can't override it.
- Query results and old object versions expire.
- DynamoDB bills per request.

With a gold layer of a few MB, the whole window was expected to cost cents. **Actual cost: $0.02** from December 6 to 10, 2026, by AWS's own estimate (Billing → Credits, which covered it).

**Superset on Athena instead of Amazon Quick.** On this account's plan, Quick Free and Plus don't include dashboards; authoring them needs Quick Enterprise, about $40 per user per month plus a $250 per account per month fee. The dashboards were already defined as code, so pointing them at Athena gives the same pattern, a BI tool over the lake through its SQL engine, for about $0. Switching between DuckDB and Athena changes only the connection: the charts, measures and filters are the same files.

**One SQL for two engines.** Athena (Trino) divides integers as integers and keeps a decimal's scale, so an on-time share of 0.92 would come out as 0 or 0.9. DuckDB doesn't, so the local dashboards never showed it. This was caught while moving the dashboards to Athena, before they ran there: every ratio measure now casts its numerator to `DOUBLE`, and the same SQL gives the same numbers on both engines.

**Why there's no Redshift.** Athena and Redshift solve different problems, and this workload only has Athena's:

| | Athena | Redshift |
|---|---|---|
| What it is | A query engine over files in S3; no storage of its own | A data warehouse: its own storage, caching, sort and distribution keys, workload management, materialized views |
| How you pay | Per data scanned (about $5 per TB), nothing while idle | Per compute time (Serverless: RPU-hours while queries run) |
| Best for | Occasional and exploratory queries over the lake | Many users hitting the same large tables all day, with predictable speed |

Here gold is a few MB and a dashboard query scans about 120 KB, so Athena costs a fraction of a cent and answers in under a second. A warehouse would add cost and moving parts without changing a number. I'd add Redshift when one of these shows up:

- **Cost crossover:** bytes scanned per query × queries per day makes Athena cost more than a small warehouse running the same load. Partitioning and Parquet push that point a long way out, so the trigger is sustained heavy use, not data size alone.
- **Concurrency and latency:** many dashboard users at once, queries queueing, or a sub-second target that Athena can't hold.
- **Workload isolation:** heavy transformations slowing down the dashboards, which Redshift's workload management separates.
- **Features the lake lacks:** incrementally refreshed materialized views, or sharing live data with another team's warehouse.

Adding it would not mean rebuilding: Redshift Spectrum reads the same Glue catalog, so the gold tables are queryable from Redshift as they are, and dbt or Superset would only switch connection. A sandbox in a separate AWS account, on Redshift Serverless's free trial credit, is the way to try it without putting the main account at risk.

### Problems found on the real account

Running every step on a real account surfaced problems that tests and the emulator couldn't show:

- **The new AWS sign-up has no root user and no IAM console users.** The account belongs to an AWS Builder ID (MFA lives there), and programmatic access comes from `aws login`. The access design above follows from that.
- **The AWS CLI package for macOS was refused by its own signature check.** Amazon signs it as "AMZN Mobile LLC". The check now matches Amazon's Apple team ID, which can't be reissued to anyone else, and requires Apple notarization.
- **Superset couldn't use the login session** until boto3's `crt` extra was added. The image build now fails if that library is missing, instead of 33 charts failing later.

### Run it on AWS

Needs an AWS account (the "Sign up for AWS (new)" kind) and Docker. Everything else installs into the repository.

1. Turn on MFA for the AWS Builder ID, and create a monthly budget with email alerts.
2. `make tools`: Terraform, the AWS CLI and its Session Manager plugin, pinned and signature-checked.
3. `make aws-login`: browser sign-in; checks the account and identity.
4. `make aws-bootstrap`, once: the state bucket, the CI roles and the VM's role.
5. `make aws-plan`, then `make aws-apply`: the lake, table, catalogs, Athena workgroup, the VM and the store database. (CI does this step after a reviewed merge.)
6. `make vm-deploy`: Airflow and Superset on the VM. The DAG runs every hour from then on.
7. `make vm-airflow-ui`, `make vm-superset` and `make vm-logins`: the two UIs, through Systems Manager.
8. `make project-pause` and `make project-resume` stop and start the VM and the database; `make aws-destroy` removes everything, data included, after two confirmations.

The store was loaded once into RDS from the laptop's store (`pg_dump`, then `pg_restore` on the VM), with the Olist files and the replay's ledger copied to the VM next to it. `make vm-replay-restart` starts it over from day 1 with a new window: it empties the lake (except the run history), the watermarks and the Glue tables, and backfills the store again ([details](../../platform/runtime/README.md#starting-the-replay-over)).

Details are in [`platform/terraform`](../../platform/terraform/README.md) and [`bi/`](bi/README.md).
