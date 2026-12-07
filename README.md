# Data Engineering Portfolio

Hands-on data engineering projects built on Databricks with public data.

| Project | What it does | Tech | Status |
|---|---|---|---|
| [NYC 311 Service Requests](projects/nyc311/) | Ingests NYC 311 data from S3 into a Databricks lakehouse (landing → raw → processed) and serves a KPI dashboard | Databricks, Spark SQL, Delta Lake, AWS S3 | Building |
| [Job Market Intelligence Platform](projects/job-market-intelligence/) | Collects job postings, processes them through Bronze/Silver/Gold layers, and adds search and an AI assistant | Databricks, PySpark, Delta Lake, Unity Catalog | Building |

Shared code: [framework/](framework/), a metadata-driven ingestion framework (RD and PD handlers, job runner CLI) used by the projects.

My day-by-day progress is in [LEARNING_LOG.md](LEARNING_LOG.md).
