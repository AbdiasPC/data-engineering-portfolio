# 01 · Retail e-commerce

**Market:** retail / e-commerce
**Status:** design complete, build not started

## Business problem

Orders keep changing after purchase: they're approved, shipped, delivered, canceled or reviewed days later. Leadership can't trust daily revenue, margin and delivery numbers, and the commercial team rebuilds reports by hand. The goal is trusted revenue, margin, customer and delivery metrics every morning.

**Who pays:** the shopper. **Key metrics:** revenue, average order value, margin by category, repeat-purchase rate, on-time delivery, conversion by channel.

## Data

- Transactional database (orders, items, payments, products, customers, sellers), replayed day by day from a public e-commerce dataset
- Website clickstream, generated so it reconciles with real orders

## Planned architecture

Database → incremental extraction → data lake (bronze, silver) → warehouse star schema → dashboards with an in-memory BI engine. Built locally first, then validated on AWS (S3, Athena, Redshift, RDS, QuickSight).
