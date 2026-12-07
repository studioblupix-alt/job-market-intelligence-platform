# NYC 311 Service Requests – Databricks Pipeline

End-to-end pipeline on public NYC 311 data: S3 → Databricks (landing → raw → processed) → KPI dashboard.

**Status:** Building. Full README with architecture and screenshots coming next.

## Folders

| Folder | Contents |
|---|---|
| `ingestion/` | Notebooks that load raw files from S3 into the landing and raw layers |
| `transformation/` | PD layer SQL (`nyc311_requests_pd.sql`): cleaning, typing, dedupe, derived KPI columns |
| `dashboard/` | Databricks dashboard export (`.lvdash.json`) and screenshots |
| `docs/` | Requirements: column mapping, business rules, data quality checks, KPI definitions |
