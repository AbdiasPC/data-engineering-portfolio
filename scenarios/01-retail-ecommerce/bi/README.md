# BI prototype: Superset on the gold layer

Five dashboards on the retail gold layer, built locally in Apache Superset before the cloud step. The point is to settle what each dashboard shows and what every number should be, so the QuickSight build in the cloud is a rebuild of known designs, checked against known numbers, not exploration on a 30-day trial clock.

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

Nothing to install besides Docker: Superset runs from the official image, plus the DuckDB driver.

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

## From here to QuickSight

For each dashboard, the rebuild follows the same files:

1. One QuickSight dataset per `datasets:` entry in `measures.yml` (the `bi_*` tables in Redshift), with the column labels from `labels`.
2. One calculated field per measure, from its `quicksight:` formula.
3. The charts and filters in `dashboards.yml`, in the same layout.
4. The numbers from `make bi-check` as the expected values.

## Known limits

- **Product views:** the simulator gives every session a product view, so "Viewed a product" is 100%. Real stores lose many visitors before that step. That's a simulator improvement for later.
- **Funnel sampling:** with `CLICKSTREAM_SCALE` below 1.0, conversion looks higher than it is. The funnel dashboard says so.
- **Repeat rates:** recent first-order months have had less time to repeat. The customers dashboard notes this and leaves out months with fewer than 100 new customers.
