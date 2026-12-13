# 02 · Payments settlement

**Market:** payments / financial services
**Status:** designed, not built yet: see the [design and execution plan](DESIGN.md)

## Business problem

Merchants pay a fee on every card transaction and expect every sale to be paid out. Money leaks between what was sold and what was settled: missing settlements, fees above contract, chargebacks. The goal is to reconcile every sale to a payout and flag every gap.

**Who pays:** merchants pay the processor. **Key metrics:** unreconciled amount, fee leakage versus contract, chargeback rate, days to settle.

## Data

- Merchant-side card transactions
- Daily settlement files from the processor, delivered with realistic problems: missing or re-sent files, layout changes, wrong encodings
