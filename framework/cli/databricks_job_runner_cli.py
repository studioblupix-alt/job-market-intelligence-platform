"""
databricks_job_runner (command-line version)

Creates or updates Databricks jobs from a config table, from any computer with Python.
Same behaviour as the notebook runner: one job per jobgrp, one task per config row
named <ctlgname>-<dbname>-<tblname>, each task runs the handler in nbookpath with
parameters env, jobgrp and tblname.

Setup (once):
    pip install databricks-sdk
    Set two environment variables (never put them in code):
        DATABRICKS_HOST  = your workspace URL, e.g. https://xxxx.cloud.databricks.com
        DATABRICKS_TOKEN = a personal access token (User settings > Developer > Access tokens)

Usage:
    python databricks_job_runner_cli.py --configtablename jobconfig.dimcsvjobconfg --jobgroup hrempdtl_ingestion
    python databricks_job_runner_cli.py --configtablename jobconfig.dimcsvjobconfg --jobgroup ALL
    python databricks_job_runner_cli.py --configtablename jobconfig.dimprcsddatajobconfg --jobgroup sales_data_summary --runjob
    python databricks_job_runner_cli.py --catalog qa --configtablename jobconfig.dimcsvjobconfg --jobgroup ALL
"""

import argparse
import re
import sys
import time
from datetime import timedelta

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs, sql

NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")


def parse_args():
    p = argparse.ArgumentParser(description="Create or update Databricks jobs from a config table.")
    p.add_argument("--configtablename", required=True,
                   help="jobconfig.dimcsvjobconfg, or a full name like dev.jobconfig.dimcsvjobconfg")
    p.add_argument("--jobgroup", required=True, help="One job group, or ALL")
    p.add_argument("--catalog", default="dev", help="Catalog used when configtablename has two parts (default dev)")
    p.add_argument("--warehouseid", default=None, help="SQL warehouse ID. Default: first warehouse found")
    p.add_argument("--runjob", action="store_true", help="Also run the job (single job group only)")
    return p.parse_args()


def full_table_name(name, catalog):
    parts = name.split(".")
    if len(parts) == 2:
        parts = [catalog] + parts
    if len(parts) != 3 or not all(NAME_RE.match(x) for x in parts):
        sys.exit(f"Invalid config table name: {name}")
    return ".".join(parts)


def run_query(w, warehouse_id, statement):
    """Run SQL on a warehouse and return a list of dicts."""
    resp = w.statement_execution.execute_statement(
        statement=statement, warehouse_id=warehouse_id, wait_timeout="50s")
    while resp.status.state in (sql.StatementState.PENDING, sql.StatementState.RUNNING):
        time.sleep(3)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != sql.StatementState.SUCCEEDED:
        msg = resp.status.error.message if resp.status.error else resp.status.state
        sys.exit(f"Query failed: {msg}")
    cols = [c.name for c in resp.manifest.schema.columns]
    data = (resp.result.data_array if resp.result and resp.result.data_array else [])
    return [dict(zip(cols, row)) for row in data]


def to_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def build_job(rows, job_group, layer):
    envs = {r["ctlgname"] for r in rows}
    if len(envs) != 1:
        sys.exit(f"Job group {job_group}: all rows must use the same ctlgname, found {envs}")
    env = envs.pop()
    tasks, emails = [], set()
    for r in rows:
        if r.get("sendemailto") and (r.get("emailntfctnlvl") or "").lower() in ("failure", "all"):
            emails.add(r["sendemailto"])
        source = r.get("adlsfileloc") or r.get("scriptpath")
        tasks.append(jobs.Task(
            task_key=f"{r['ctlgname']}-{r['dbname']}-{r['tblname']}",
            description=f"Load {r['ctlgname']}.{r['dbname']}.{r['tblname']} from {source}",
            notebook_task=jobs.NotebookTask(
                notebook_path=r["nbookpath"],
                source=jobs.Source.WORKSPACE,
                base_parameters={"env": r["ctlgname"], "jobgrp": r["jobgrp"], "tblname": r["tblname"]},
            ),
            max_retries=to_int(r.get("tskmaxretries")),
            min_retry_interval_millis=60000,
            timeout_seconds=to_int(r.get("tsktimeoutseconds")),
        ))
    return dict(
        name=job_group,
        tasks=tasks,
        max_concurrent_runs=1,
        email_notifications=jobs.JobEmailNotifications(on_failure=sorted(emails)),
        tags={"env": env, "layer": layer, "framework": "csv_load" if layer == "rd" else "pd_load"},
    )


def main():
    args = parse_args()
    config_table = full_table_name(args.configtablename, args.catalog)
    job_group = args.jobgroup.strip()
    if job_group.upper() != "ALL" and not NAME_RE.match(job_group):
        sys.exit(f"Invalid job group: {job_group}")
    layer = "pd" if "prcsd" in config_table.lower() else "rd"

    w = WorkspaceClient()   # reads DATABRICKS_HOST and DATABRICKS_TOKEN
    warehouse_id = args.warehouseid
    if not warehouse_id:
        warehouses = list(w.warehouses.list())
        if not warehouses:
            sys.exit("No SQL warehouse found. Pass --warehouseid.")
        warehouse_id = warehouses[0].id

    where = "lower(tskactvflg) = 'y'"
    if job_group.upper() != "ALL":
        where += f" AND jobgrp = '{job_group}'"
    rows = run_query(w, warehouse_id, f"SELECT * FROM {config_table} WHERE {where}")
    if not rows:
        sys.exit(f"No active rows in {config_table} for jobgroup = {job_group}")

    groups = {}
    for r in rows:
        groups.setdefault(r["jobgrp"], []).append(r)
    print(f"Layer: {layer.upper()} | Config table: {config_table} | Job groups to sync: {len(groups)}")

    job_ids = {}
    for g, grp_rows in groups.items():
        settings = build_job(grp_rows, g, layer)
        existing = list(w.jobs.list(name=g))
        if existing:
            job_id = existing[0].job_id
            w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(**settings))
            action = "updated"
        else:
            job_id = w.jobs.create(**settings).job_id
            action = "created"
        job_ids[g] = job_id
        print(f"{g}: job {action} (job_id {job_id}) with tasks {[t.task_key for t in settings['tasks']]}")

    if args.runjob:
        if job_group.upper() == "ALL":
            sys.exit("--runjob works with a single job group only.")
        print("Triggering run and waiting for it to finish...")
        run = w.jobs.run_now(job_id=job_ids[job_group]).result(timeout=timedelta(minutes=30))
        print(f"Run finished: {run.state.result_state}")
        print(f"Run page: {run.run_page_url}")
    else:
        print("Jobs are ready. Open Jobs & Pipelines and click Run now on the job you want.")


if __name__ == "__main__":
    main()