# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A take-home technical assessment for a Data Engineer role. The brief (in Spanish) is in `README.md`. The task is to build a medallion-architecture ETL (Bronze / Silver / Gold) over six Brazilian e-commerce CSVs that contain deliberate data-quality defects (nulls, duplicates, out-of-range values, inconsistent casing, broken referential integrity).

**The implementation does not exist yet.** As of now the repo contains only the spec and `data/raw/*.csv`. Any code, Dockerfile, tests, or notebook needs to be created from scratch and must satisfy the constraints in `README.md`.

## Hard constraints from the spec

- Must run end-to-end via `docker compose up` — evaluator will not install local deps.
- Python only. Library choice (Polars / Pandas / DuckDB / etc.) must be justified in the solution's README.
- All three layers must persist as Parquet.
- Each layer (Bronze, Silver, Gold) must emit a **data-quality report** with the columns: `check_name, table, column, records_checked, records_failed, pct_failed, stage, executed_at`. This is explicitly weighted in evaluation — don't treat it as optional logging.
- Pytest unit tests covering the critical transformation functions.
- Jupyter notebook walking through raw → bronze → silver → gold with the quality tables visible.
- No no-code tools (Airbyte, Fivetran). No using generative AI to author the whole solution — the candidate must be able to defend every decision verbally, so prefer explainable choices over clever ones.

## Source data shape

All files live in `data/raw/`. Schemas (header row only — values vary):

| File | Columns |
|---|---|
| `customers.csv` | `customer_id, customer_name, email, city, state, created_at` |
| `products.csv` | `product_id, product_name, category, price, weight_kg` |
| `orders.csv` | `order_id, customer_id, status, order_date, approved_at, delivered_at` |
| `order_items.csv` | `item_id, order_id, product_id, quantity, unit_price, freight_value` |
| `payments.csv` | `payment_id, order_id, payment_type, installments, amount` |
| `reviews.csv` | `review_id, order_id, score, title, comment, created_at` |

Foreign keys to validate in Silver: `orders.customer_id → customers`, `order_items.order_id → orders`, `order_items.product_id → products`, `payments.order_id → orders`, `reviews.order_id → orders`.

Known issue spotted on inspection: `reviews.csv` contains exact-duplicate rows (e.g. `REV-000001` repeats). Expect similar issues across the other files — discover them in Bronze, fix them in Silver, and report counts at each stage rather than silently dropping.

## Suggested Gold tables (from spec)

`gold_sales_by_state`, `gold_product_performance`, `gold_customer_segments` (RFM-style), `gold_monthly_kpis`. At least three required; alternatives are allowed if justified.

## Evaluation weighting (from spec)

Architecture 25%, code quality 20%, observability/DQ 15%, business logic 25%, tests 10%, docs 5%. When trading off effort, weight architecture and business-logic depth highest, but never skip the DQ tables — they're scored separately and are easy points.
