# NYC 311 Service Requests – Databricks Pipeline

End-to-end pipeline on public NYC 311 data: S3 → Databricks (landing → raw → processed) → KPI dashboard.

**Status:** Building. Full README with architecture and screenshots coming next.

## Folders

| Folder | Contents |
|---|---|
| `ingestion/aws_lambda/` | Lambda functions: pull the NYC 311 API into S3 weekly, then copy each new file into a Databricks Volume |
| `config/` | Config rows for the [framework](../../framework/): RD load and PD loads |
| `transformation/` | PD scripts: `nyc_311_request` (cleaning, typing, dedupe, derived columns) and `nyc_311_kpi` (KPI logic) |
| `dashboard/` | Databricks dashboard export (`.lvdash.json`) and screenshots |
| `docs/` | Requirements: column mapping, business rules, data quality checks, KPI definitions |
