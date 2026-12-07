# NYC 311 Service Requests – End-to-End Data Pipeline

A weekly, fully automated pipeline on public NYC 311 data: an AWS Lambda pulls changed requests from the NYC Open Data API, an event moves each file into Databricks, a config-driven framework loads the raw (RD) and processed (PD) layers, and a Databricks AI/BI dashboard shows volume, SLA, resolution time, backlog and hotspots.

**Live report:** https://studioblupix-alt.github.io/job-market-intelligence-platform/nyc311/ (rebuilt every Monday by GitHub Actions)

![Dashboard overview](dashboard/screenshots/01_overview.png)

## Architecture

```mermaid
flowchart LR
    API[NYC Open Data API] -->|every Monday, EventBridge| L1[Lambda: nyc311_ingest]
    L1 -->|CSV| S3[(S3 bucket)]
    S3 -->|S3 event| L2[Lambda: nyc311_s3_to_databricks]
    L2 -->|Files API| VOL[(Unity Catalog Volume: inbound)]
    VOL -->|RD handler| RD[lz_raw.nyc_311<br/>view rd_azure.nyc_311]
    RD -->|PD handler + nyc_311_request.py| PD[pd_reporting.nyc_311<br/>one row per request]
    PD -->|PD handler + nyc_311_kpi.py| KPI[pd_reporting.nyc_311_kpi<br/>daily aggregates]
    PD --> DASH[AI/BI dashboard]
    KPI --> DASH
    KPI -->|GitHub Actions, SQL API| WEB[Public report page<br/>GitHub Pages]
```

## How it works

**1. Ingestion (AWS)**
- `nyc311_ingest` runs every Monday. It requests rows **created, closed or updated** in the last 8 days (7 days plus 1 day overlap, so one missed run loses nothing), using keyset paging on `unique_key`, retries with exponential backoff on 429/5xx, and fails loudly on schema changes or stalled paging. Each run writes one uniquely named CSV to S3.
- The S3 upload event triggers `nyc311_s3_to_databricks`, which copies the file into a Unity Catalog Volume through the Databricks Files API. The Databricks token is read from SSM Parameter Store (encrypted); all other settings come from environment variables.

**2. Raw layer (RD)**
- Loaded by the [metadata-driven framework](../../framework/): one config row (`config/rd_jobconfig.sql`) tells the RD handler where the files are, the file pattern and the load type.
- Files already loaded (same name and size) are skipped, every file is logged and archived, and every run is written to a run log.

**3. Processed layer (PD)**
- `transformation/nyc_311_request.py`: one row per request (latest version), proper types, standardised text, SLA status, resolution time, repeat-complaint detection (same address and type within 30 days), a ~100 m hotspot grid and data quality flags. Bad rows are **flagged, not deleted**.
- `transformation/nyc_311_kpi.py`: daily aggregates by borough, complaint group and agency (volume, closure rate, SLA, P50/P90 resolution time, repeat rate, DQ counts).
- Column mapping, business rules, DQ checks and KPI definitions are in [`docs/nyc311_pd_requirements.xlsx`](docs/nyc311_pd_requirements.xlsx).

**4. Orchestration**
- Databricks jobs are created from the config tables by the framework's job runner CLI, and run the code straight from this Git repo (a Databricks Git folder), so the deployed code always matches GitHub.
- The KPI table is built only after the RD and PD loads succeed (enforced by the job schedule, so `dependson` is empty in the config).

## Dashboard

Rolling last 28 complete days, refreshed every Monday. Definition: [`dashboard/nyc_311_kpi.lvdash.json`](dashboard/nyc_311_kpi.lvdash.json).

![Agencies and backlog](dashboard/screenshots/02_agencies_backlog.png)
![Weekday by hour and hotspots](dashboard/screenshots/03_patterns_map.png)

## Engineering decisions

| Decision | Why |
|---|---|
| Incremental pull on created, closed **and** updated dates | Requests change status after they are created; new-rows-only would miss closures |
| 8-day lookback for a weekly job | One late or failed run does not lose data |
| Two Lambdas instead of one | Each does one job; Databricks is only triggered when a file actually lands |
| Dedupe on `unique_key`, latest version wins | Weekly files overlap, so the same request arrives several times |
| Flag bad rows instead of dropping them | Nothing is silently lost; consumers decide what to filter |
| Percentiles (P50/P90) instead of averages | A few very slow requests would distort an average |
| Config, secrets and code kept apart | Same code can run in another environment; no secrets in the repo |

## Data notes

- **SLA compliance** depends on `due_date`, which NYC 311 fills in for only a small share of requests. In the current window only DSNY has enough of them, so the SLA chart shows one agency. Closure rate is the better cross-agency measure.
- **Partial history before 18 Nov 2026**: the first load looked back 8 days, so earlier dates only contain older requests that were later updated. The 28-day window is fully covered from mid-December 2026.

## Repo layout

| Folder | Contents |
|---|---|
| `ingestion/aws_lambda/` | The two Lambda functions |
| `config/` | RD and PD config rows for the framework (rerunnable DELETE + INSERT) |
| `transformation/` | PD scripts |
| `dashboard/` | Dashboard definition and screenshots |
| `report/` | `build_report.py`: builds the public HTML report from the same SQL as the dashboard (run weekly by `.github/workflows/nyc311-report.yml`) |
| `docs/` | Requirements: column mapping, business rules, DQ checks, KPIs |

## Run it yourself

1. Run [`framework/setup/01_environment_setup.py`](../../framework/setup/01_environment_setup.py) to create the catalog, schemas and config tables.
2. Create a Volume for the inbound and archive files, and run the two files in `config/`.
3. Deploy the two Lambdas with these environment variables: `BUCKET_NAME` (ingest), and `DATABRICKS_HOST`, `VOLUME_DIR`, `TOKEN_PARAM` (S3 to Databricks). Store a Databricks token in SSM Parameter Store under `TOKEN_PARAM`.
4. Create the jobs with the [job runner CLI](../../framework/cli/databricks_job_runner_cli.py), then import the dashboard JSON.

**Tech:** AWS Lambda, S3, EventBridge, SSM Parameter Store · Databricks (Unity Catalog, Volumes, Jobs, AI/BI dashboards) · PySpark · Spark SQL · Delta Lake · Python
