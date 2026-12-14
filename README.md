# Data Engineering Portfolio

Hands-on data engineering projects built on Databricks with public data.

| Project | What it does | Tech | Status |
|---|---|---|---|
| [NYC 311 Service Requests](projects/nyc311/) | Weekly pipeline: NYC Open Data API → AWS Lambda → S3 → Databricks (raw → processed) → KPI dashboard | AWS Lambda, S3, Databricks, PySpark, Delta Lake | Live (weekly) |
| [Job Market Intelligence Platform](projects/job-market-intelligence/) | Collects job postings, processes them through Bronze/Silver/Gold layers, and adds search and an AI assistant | Databricks, PySpark, Delta Lake, Unity Catalog | Building |

[Practice lab](projects/practice_lab/): a generated company dataset (customers, orders CDC, employees, logins, security events, bookings) delivered as daily files, for practising CDC, SCD and interview SQL.

Shared code: [framework/](framework/), a metadata-driven ingestion framework (RD and PD handlers, job runner CLI) used by the projects.

My day-by-day progress is in [LEARNING_LOG.md](LEARNING_LOG.md).
