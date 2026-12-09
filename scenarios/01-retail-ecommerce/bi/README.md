# BI prototype: Superset on the gold layer

Five dashboards on the retail gold layer, built locally in Apache Superset before the cloud step. The point is to settle what each dashboard shows and what every number should be, so the cloud step is a change of connection, checked against known numbers, not a rebuild.

| Dashboard | Answers |
|---|---|
| **Sales** | How much demand (GMV) and kept revenue (net revenue), from which categories and regions, and how it trends |
| **Delivery performance** | How often orders arrive on time, how early or late against the promise, and whether the seller or the carrier caused the delay |
| **Vouchers** | How much is paid with vouchers, and whether vouchers look like compensation (after bad experiences) or campaigns |
| **Website funnel** | How sessions convert by channel and device, step by step |
| **Customers** | How many people buy, how many come back, by region and first-order month |

![Sales dashboard](screenshots/sales.png)

<details><summary>The other four dashboards</summary>

![Delivery performance](screenshots/delivery.png)
![Vouchers](screenshots/vouchers.png)
![Website funnel](screenshots/funnel.png)
![Customers](screenshots/customers.png)

</details>

Screenshots from the full Olist dataset with seven replayed days. Olist data © Olist, [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/).

## Run it

With gold built (`make transform`) and Docker running:

```bash
make bi-up       # build the image, snapshot gold, start Superset, import the dashboards
                 # → http://localhost:8088, admin / admin
make bi-refresh  # after new data or a dashboard change: re-snapshot and re-import
make bi-check    # run every chart through Superset and print the headline numbers
make bi-down     # stop Superset (dashboards and users stay in data/superset)
```

Nothing to install besides Docker: Superset runs from the official image, plus the DuckDB and Athena drivers.

### On AWS: the same dashboards through Athena

```bash
make publish ON_AWS=1   # silver and gold to the lake as Parquet, tables in the Glue catalog
make bi-up ON_AWS=1     # same dashboards, reading gold through Athena
make bi-check           # every chart, now answered by Athena
```

Only the connection changes. Charts, measures and filters are the same files, and the database keeps its id, so switching back and forth re-points the existing dashboards instead of copying them. Superset uses your `aws login` session: `~/.aws` is shared with the container, and boto3 refreshes the short-lived credentials like the CLI does, for up to 12 hours. After that, run `make aws-login` again.

Every query runs in the `retail` workgroup, so the 1 GB scan limit and the expiring results bucket apply. Gold is a few MB, so a full dashboard costs a fraction of a cent.

The ratio measures cast their numerator to `DOUBLE`, because Athena (Trino) divides integers as integers and keeps a decimal's scale. Without the cast, an on-time share of 0.92 would come out as 0 or 0.9. The same SQL gives the same numbers on DuckDB and on Athena.

Amazon Quick isn't used. On this account's plan, Quick Free and Plus don't include dashboards; building them needs Quick Enterprise ($40 per user per month plus a $250 per account per month fee). Superset on Athena shows the same pattern, a BI tool over the lake through its SQL engine, at almost no cost.

## How it's built

**Dashboards as code.** Two files in this folder define everything:

- [`measures.yml`](measures.yml) holds every number a dashboard shows. Each measure has a plain-English definition, its Superset SQL, its QuickSight formula and its format. Superset stores them as each dataset's metrics, with the QuickSight formula kept alongside.
- [`dashboards.yml`](dashboards.yml) is a short spec of the charts and dashboards: type, dataset, measures, grouping, filters and layout.

`make bi-up` turns them into a Superset import bundle (`python -m retail.bi bundle`) and imports it with overwrite, so the dashboards always match the files. A change goes through a pull request like any other code. Editing in the UI works too, but the next import replaces those edits. Export them back into the spec if they should stay.

**Logic lives in gold, not in the BI tool.** The four `bi_*` tables in gold (dbt models) do the joins and turn yes/no facts into 0/1 columns, since QuickSight has no boolean type. What's left in the BI tool is sums and ratios of sums. So the two tools can't disagree on the business logic, and every rate is `sum(flag) / sum(base flag)` in both. An average of row-level ratios is never used, because it gives wrong totals.

**A snapshot, not the live warehouse.** Superset reads `data/bi/retail.duckdb`, a read-only copy of gold (`make bi-snapshot`). Airflow rebuilds the warehouse every hour, and DuckDB allows one writer: reading the copy means Superset never blocks a build, and numbers don't change mid-session. The copy is written aside and renamed into place, so it's never half-written.

## Checks

| Check | Where |
|---|---|
| Every measure is complete (definition, Superset SQL, QuickSight formula); ratios divide sums in both tools | `tests/test_bi.py` |
| A typo in a measure, a measure from another dataset, or a chart on no dashboard fails the build | `tests/test_bi.py` |
| Every measure's SQL runs on its table; the headline numbers equal independent results (GMV, net revenue, orders, voucher spend, customers and sessions from the store; on-time rate straight from gold) | `tests/test_silver.py` |
| The bundle is consistent: each chart's measures and columns exist on its dataset, and each dashboard points at real charts and datasets | `tests/test_silver.py` |
| The dbt `bi_*` tables carry exactly the gold numbers | `dbt/tests/assert_bi_models_match_gold.sql` |
| Every chart runs through Superset's own query engine | `make bi-check`, CI |
| Every dashboard renders in a browser, with no chart errors; screenshots kept | `platform/superset/check_ui.py`, CI |

## If QuickSight is used later

The dashboards run on Athena through Superset (above), so QuickSight isn't part of the build. The files are ready for it anyway:

1. One QuickSight dataset per `datasets:` entry in `measures.yml` (the `bi_*` tables, through Athena), with the column labels from `labels`.
2. One calculated field per measure, from its `quicksight:` formula.
3. The charts and filters in `dashboards.yml`, in the same layout.
4. The numbers from `make bi-check` as the expected values.

## Known limits

- **Product views:** the simulator gives every session a product view, so "Viewed a product" is 100%. Real stores lose many visitors before that step. That's a simulator improvement for later.
- **Funnel sampling:** with `CLICKSTREAM_SCALE` below 1.0, conversion looks higher than it is. The funnel dashboard says so.
- **Repeat rates:** recent first-order months have had less time to repeat. The customers dashboard notes this and leaves out months with fewer than 100 new customers.
