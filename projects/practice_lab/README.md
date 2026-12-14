# Practice Lab – Company Dataset with Daily CDC Files

A generated company dataset for practising production data engineering and interview SQL: seven related tables, delivered as daily CSV files the way a real source system sends them, with duplicates, late events, deletes and messy values built in on purpose. Files are loaded by the [metadata-driven framework](../../framework/) like any other source.

## Tables

| Table | Grain | Day 0 | Every later day |
|---|---|---|---|
| `customers` | one row per customer version | 500 customers + 6 duplicate rows | 3–8 sign-ups, 6–12 changes (address, mobile, segment) |
| `products` | one row per product version | 60 products in 6 categories | 0–3 price changes |
| `employees` | one row per employee version | 4-level hierarchy (CEO → heads → managers → staff) | raises, department moves, joiners, leavers |
| `orders_cdc` | one row per change event | 1,500 INSERT events | 60–100 INSERTs, 30–50 UPDATEs, 3–8 DELETEs |
| `logins` | one row per login attempt | logins of the day | logins of the day, including failed-login bursts |
| `security_events` | one row per security event | events of the day | brute force (blocked / succeeded), new device, password reset, MFA disabled |
| `bookings` | one row per booking | resource bookings | resource bookings |

Columns are listed at the top of [`generator/generate_practice_data.py`](generator/generate_practice_data.py) (`COLUMNS`).

## Problems built in on purpose

Counts from a backfill of 1 Nov – 14 Dec 2026:

| Problem | Where | Count |
|---|---|---|
| Duplicate events (same change delivered twice) | `orders_cdc` | 158 |
| Late events (arrive the next day with their original `event_ts`) | `orders_cdc` | ~15% of updates |
| Late events that change the answer if you trust arrival order | `orders_cdc` | 10 orders |
| Soft deletes (`op_type = 'DELETE'`) | `orders_cdc` | 265 events |
| Several versions of the same entity | `customers`, `products`, `employees` | 307 customers, 76 price changes |
| Exact duplicate rows in an extract | `customers` day 0 | 6 |
| Mobile numbers in five formats, some missing | `customers` | 48 missing |
| Names with stray spaces or the wrong case, upper-case emails, missing pincodes | `customers` | a few per file |
| Overlapping bookings that slipped through | `bookings` | 44 of 814 |
| Brute-force bursts, 40% ending in a successful login | `logins`, `security_events` | 85 bursts |

## Interview questions this data covers

| Question | Tables |
|---|---|
| Current state from a CDC feed with duplicates, late updates and deletes | `orders_cdc` |
| Incremental upsert with MERGE, including deletes | `orders_cdc` |
| SCD Type 2 (address and segment history), price history | `customers`, `products` |
| Employee hierarchy with a recursive CTE; salary per level / department | `employees` |
| Longest login streak, users active 3+ consecutive days | `logins` |
| Sessionization | `logins` |
| Cohort retention by signup month | `customers` + `logins` |
| Overlapping bookings | `bookings` |
| Missing dates in a series | `logins`, `orders_cdc` |
| Breach detection: N failures then a success within minutes | `logins`, `security_events` |
| Cleaning and standardising (mobile, names, email) | `customers` |
| Revenue, top-N per group, running totals | `orders_cdc` + `products` |

## How to run

1. **Generate the files.** Run [`generator/generate_practice_data.py`](generator/generate_practice_data.py) in Databricks with `mode = backfill` once; it writes every day from 1 Nov 2026 to `end_date` into `/Volumes/dev/lz_raw/inbound/practice/<table>/<table>_<YYYYMMDD>.csv`. Then schedule it daily with `mode = daily` to simulate a live source. The same `end_date` always produces the same files, so reruns are safe.
2. **Register the tables.** Run [`config/rd_jobconfig.sql`](config/rd_jobconfig.sql): seven config rows in one job group, `practice_lab_ingestion`.
3. **Create and run the job** with the [job runner CLI](../../framework/cli/databricks_job_runner_cli.py): `--configtablename jobconfig.dimcsvjobconfg --jobgroup practice_lab_ingestion --runjob`.

Each file lands as text in `dev.lz_raw.practice_<table>`, with a business view `dev.rd_raw.practice_<table>`. Processed (PD) tables are built per exercise.

Run it locally to inspect the files: `python generate_practice_data.py --out ./lab --end 2026-12-14`
