# Metadata-driven ingestion framework (Databricks)

A small framework that loads tables from config rows instead of one notebook per table.
Adding a new table means adding a config row, not writing new code.

| Folder | Contents |
|---|---|
| `rd/process_handler_csv_load.py` | RD handler: loads new CSV files from a Volume into a landing Delta table, skips files already loaded, archives them, refreshes the RD business view |
| `pd/process_handler_pd_load.py` | PD handler: checks dependencies, runs the table's SQL or PySpark script, loads the result (overwrite, append or merge), refreshes the PD business view |
| `cli/databricks_job_runner_cli.py` | Creates or updates one Databricks job per job group from the config table |
| `setup/01_environment_setup.py` | Creates the catalog, schemas, volumes and the config and log tables (run once) |

## Config and log tables

- `jobconfig.dimcsvjobconfg`: one row per RD table (source location, file pattern, load type, keys)
- `jobconfig.dimprcsddatajobconfg`: one row per PD table (script path, load type, dependencies)
- `jobconfig.jobrunlog`: one row per task run (status, rows, errors)
- `jobconfig.fileprocessinglog`: one row per loaded file (name, size, run id), used to skip files already loaded

Projects that use the framework keep their own config rows and scripts, e.g. `projects/nyc311/config/`.
