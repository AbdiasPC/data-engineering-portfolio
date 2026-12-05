# 01 · Retail e-commerce

**Market:** retail / e-commerce
**Status:** in progress: data sources done (store backfill, daily replay, clickstream); ingestion next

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
| Daily replay (`replay.py`) | New orders, status changes, reviews and price changes, day by day, recorded in the truth ledger | Done |
| Clickstream (`clickstream.py`) | Web sessions around the real orders, so the funnel reconciles with sales | Done |
| Ingestion | Incremental extraction from the store and clickstream into the data lake | Next |

## Run it locally

Requires [uv](https://docs.astral.sh/uv/), Docker and a [Kaggle API token](https://www.kaggle.com/docs/api) saved in `~/.kaggle/access_token` (or set as `KAGGLE_API_TOKEN`).

```bash
make setup           # Python environment (pinned Python, via uv)
make data-download   # Olist dataset into data/olist (not committed)
make db-up           # local Postgres 16 container
make backfill        # reset store and ledger, load history; the last 90 days are kept for the replay
make replay DAYS=30  # replay the next 30 simulated days, store and clickstream (run again to continue)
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

Olist has no web events, so they're generated around the orders replayed each day, written to `data/raw/clickstream/dt=YYYY-MM-DD/hour=HH/` as gzipped JSON Lines (the layout the data lake will use).

- **Every order has a converting session:** landing page, a view and add-to-cart for each product bought, checkout, then a `purchase` event with the real `order_id` at the real purchase time.
- **Browsing sessions** are sized so about 2.5% of sessions convert. Views favour products that really sell; about 10% add to cart, and a quarter of those start checkout and abandon it.
- **Channels:** Google ads, organic search, direct, Facebook, email and Instagram. Email (2×) and direct (1.5×) convert better than average; paid and organic social worse (0.6×). **Devices:** 60% mobile, 35% desktop, 5% tablet.
- **Realistic problems:** about 1% of events duplicated (same `event_id`), 1% arriving one or two days late (in `hour=00` of the arrival day, file `late-from-<day>`), and 15% of sessions from a newer app sending `schema_version` 2 with an extra `app_version` field. Every duplicate and delay is recorded in the truth ledger.
- **Sampling:** `CLICKSTREAM_SCALE` (default 0.1 locally) keeps a share of *browsing* sessions only. Purchases are never sampled, so they always match orders. At full scale, a day is about 8,000 sessions and 30,000 events.

### Two kinds of time

Business timestamps (`purchased_at`, `shipped_at`, ...) are **simulated** time. `updated_at` is **technical** time: the real moment the database changed the row. Incremental extraction uses `updated_at` as its watermark, exactly as it would against a real application database.
