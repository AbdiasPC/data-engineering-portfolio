# 01 · Retail e-commerce

**Market:** retail / e-commerce
**Status:** in progress: historical backfill done; daily replay and clickstream next

## Business problem

Orders keep changing after purchase: they're approved, shipped, delivered, canceled or reviewed days later. Leadership can't trust daily revenue, margin and delivery numbers, and the commercial team rebuilds reports by hand. The goal is trusted revenue, margin, customer and delivery metrics every morning.

**Who pays:** the shopper. **Key metrics:** revenue, average order value, margin by category, repeat-purchase rate, on-time delivery, conversion by channel.

## Data

- Transactional database (orders, items, payments, products, customers, sellers), replayed day by day from a public e-commerce dataset
- Website clickstream, generated so it reconciles with real orders

## Planned architecture

Database → incremental extraction → data lake (bronze, silver) → warehouse star schema → dashboards with an in-memory BI engine. Built locally first, then validated on AWS (S3, Athena, Redshift, RDS, QuickSight).

## Progress

| Step | What it does | Status |
|---|---|---|
| Olist loader (`olist.py`) | Reads and types the eight Olist files; fails loudly on missing files or columns | Done |
| Date shift and status timeline (`timeline.py`) | Moves Olist forward by whole weeks; rebuilds each order's status history and the store as of any moment | Done |
| Store schema (`sql/schema.sql`) | Postgres tables with soft deletes, `updated_at` triggers for incremental extraction, status history, simulation state | Done |
| Backfill (`backfill.py`) | Loads everything before the last 90 days, exactly as the store looked then | Done |
| Daily replay | New orders, status changes, reviews and price changes, day by day, recorded in the truth ledger | Next |
| Clickstream | Web sessions around the real orders, so the funnel reconciles with sales | Planned |

## Run it locally

Requires [uv](https://docs.astral.sh/uv/), Docker and a [Kaggle API token](https://www.kaggle.com/docs/api) saved in `~/.kaggle/access_token` (or set as `KAGGLE_API_TOKEN`).

```bash
make setup           # Python environment (pinned Python, via uv)
make data-download   # Olist dataset into data/olist (not committed)
make db-up           # local Postgres 16 container
make backfill        # load history; the last 90 days are kept for the replay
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

### Two kinds of time

Business timestamps (`purchased_at`, `shipped_at`, ...) are **simulated** time. `updated_at` is **technical** time: the real moment the database changed the row. Incremental extraction uses `updated_at` as its watermark, exactly as it would against a real application database.
