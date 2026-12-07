# Databricks notebook source
# MAGIC %md
# MAGIC # process_handler_pd_load (PD layer)
# MAGIC
# MAGIC Generic PD handler. No business logic here: the logic lives in the script at `scriptpath`.
# MAGIC Parameters (passed by the job): **env**, **jobgrp**, **tblname** (empty = all rows in the job group).
# MAGIC
# MAGIC `scriptpath` can point to a **`.sql`** file or a **`.py`** file:
# MAGIC - **`.sql`**: may have several statements separated by `;`. The last one must be the SELECT that returns the result.
# MAGIC - **`.py`**: a PySpark script. It must end with a Spark DataFrame in a variable named **`result_df`**.
# MAGIC   The script can use `spark`, `dbutils` and `params` (a dict with `env` and the `sparkparms` values).
# MAGIC
# MAGIC For each active row in `<env>.jobconfig.dimprcsddatajobconfg`:
# MAGIC 1. **Dependency check** (`dpndnttblrfrshcheck = 'Y'`): every table of the job group(s) in `dependson`
# MAGIC    must have run successfully today, according to `jobrunlog`.
# MAGIC 2. **Run the script** at `scriptpath` in the env catalog, so scripts use two-part names like `rd_azure.sales_data`.
# MAGIC    Placeholders like `${env}` and any `sparkparms` (format `key=value;key2=value2`) are replaced first.
# MAGIC 3. Write the result to the **working table** `<prcssngdbname>.<stgntblname>`.
# MAGIC 4. Load it into the **real table** `<stgndbname>.<stgntblname>` using `loadtype`
# MAGIC    (overwrite = full load, append, or merge on `prikeys`). A full load that returns 0 rows is stopped.
# MAGIC 5. Create or refresh the **business view** `<dbname>.<tblname>`.
# MAGIC 6. Write one row to `jobrunlog` with layer = PD.

# COMMAND ----------

import re
import uuid
from datetime import datetime
from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("jobgrp", "sales_data_summary")
dbutils.widgets.text("tblname", "")
ENV = dbutils.widgets.get("env").strip().lower()
JOBGRP = dbutils.widgets.get("jobgrp").strip()
TBLNAME = dbutils.widgets.get("tblname").strip()

if ENV not in ("dev", "qa", "prd"):
    raise ValueError(f"env must be dev, qa or prd, not '{ENV}'")
if not JOBGRP:
    raise ValueError("Parameter 'jobgrp' is required")

CONFIG_TBL = f"{ENV}.jobconfig.dimprcsddatajobconfg"
RUNLOG_TBL = f"{ENV}.jobconfig.jobrunlog"
print(f"Environment: {ENV} | Job group: {JOBGRP} | Table: {TBLNAME or 'all'}")

# COMMAND ----------

def is_y(value):
    return (value or "").strip().upper() == "Y"


def object_type(full_name):
    """'VIEW', 'MANAGED', 'EXTERNAL', or None if it doesn't exist."""
    catalog, schema, name = full_name.split(".")
    rows = spark.sql(f"""
        SELECT table_type FROM {catalog}.information_schema.tables
        WHERE table_schema = '{schema}' AND table_name = '{name}'
    """).collect()
    return rows[0].table_type if rows else None


def check_dependencies(cfg):
    """Every table loaded by the dependson job group(s) must have a successful run today."""
    if not is_y(cfg.dpndnttblrfrshcheck) or not cfg.dependson:
        return
    today = datetime.now().date()
    for dep in [d.strip() for d in cfg.dependson.split(",") if d.strip()]:
        runs = (spark.table(RUNLOG_TBL).filter(F.col("jobgrp") == dep)
                .select("tgttable", "status", "starttime").collect())
        if not runs:
            raise Exception(f"Dependency check failed: job group '{dep}' has never run.")
        latest = {}
        for r in runs:   # latest run per table of the dependency job group
            if r.tgttable not in latest or r.starttime > latest[r.tgttable].starttime:
                latest[r.tgttable] = r
        for table, r in latest.items():
            if r.status not in ("SUCCESS", "NO_NEW_FILES"):
                raise Exception(f"Dependency check failed: last run of {table} ({dep}) is {r.status}.")
            if r.starttime.date() != today:
                raise Exception(f"Dependency check failed: {table} ({dep}) has not run today "
                                f"(last run {r.starttime}).")
        print(f"Dependency OK: {dep} refreshed today ({len(latest)} table(s)).")


def get_params(cfg):
    """Parameters available to the script: env plus the sparkparms values."""
    params = {"env": cfg.ctlgname}
    for pair in (cfg.sparkparms or "").split(";"):
        if "=" in pair:
            k, v = pair.split("=", 1)
            params[k.strip()] = v.strip()
    return params


def read_script(cfg):
    """Read the script file and replace ${env} and sparkparms placeholders."""
    with open(cfg.scriptpath, "r") as fh:
        text = fh.read()
    for k, v in get_params(cfg).items():
        text = text.replace("${" + k + "}", v)
    leftover = re.findall(r"\$\{[^}]+\}", text)
    if leftover:
        raise Exception(f"Unreplaced placeholders in {cfg.scriptpath}: {leftover}")
    return text


def run_sql_script(cfg):
    """Run all statements; the last one must be the SELECT that returns the result."""
    statements = [s.strip() for s in read_script(cfg).split(";") if s.strip()]
    statements = [s for s in statements
                  if not all(line.strip().startswith("--") or not line.strip()
                             for line in s.splitlines())]
    if not statements:
        raise Exception(f"No SQL statements found in {cfg.scriptpath}")
    for stmt in statements[:-1]:
        spark.sql(stmt)
    return spark.sql(statements[-1])


def run_python_script(cfg):
    """Run a PySpark script. It must leave a Spark DataFrame in a variable named result_df."""
    code = read_script(cfg)
    namespace = {
        "__name__": "pd_script",
        "spark": spark,
        "dbutils": dbutils,
        "params": get_params(cfg),
    }
    exec(compile(code, cfg.scriptpath, "exec"), namespace)
    result = namespace.get("result_df")
    if result is None or not hasattr(result, "write") or not hasattr(result, "columns"):
        raise Exception(f"{cfg.scriptpath} must set a Spark DataFrame in a variable named 'result_df'")
    return result


def run_script(cfg):
    """Run the script in the env catalog; .py runs as PySpark, anything else runs as SQL."""
    spark.sql(f"USE CATALOG {cfg.ctlgname}")
    if cfg.scriptpath.strip().lower().endswith(".py"):
        return run_python_script(cfg)
    return run_sql_script(cfg)


def load_table(cfg, df, real_table):
    load_type = (cfg.loadtype or "overwrite").strip().lower()
    partition_cols = [c.strip() for c in (cfg.partitioncols or "").split(",") if c.strip()]
    exists = spark.catalog.tableExists(real_table)

    if load_type == "merge" and exists:
        keys = [k.strip() for k in cfg.prikeys.split(",")]
        df.createOrReplaceTempView("_pd_merge_src")
        on_clause = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        spark.sql(f"""
            MERGE INTO {real_table} t USING _pd_merge_src s ON {on_clause}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        return

    mode = "append" if load_type == "append" else "overwrite"
    writer = df.write.mode(mode).option("mergeSchema", "true")
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
    elif partition_cols and not exists:
        writer = writer.partitionBy(*partition_cols)
    writer.saveAsTable(real_table)


def refresh_view(view_name, real_table):
    existing = object_type(view_name)
    if existing and existing != "VIEW":
        raise Exception(f"{view_name} exists as a {existing} table, not a view. "
                        f"Move or drop it before the framework can create the business view.")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {view_name}
        COMMENT 'Business view on {real_table}, maintained by process_handler_pd_load'
        AS SELECT * FROM {real_table}
    """)


def log_run(run_id, view_name, status, rows_loaded, error, start):
    schema = ("runid STRING, jobgrp STRING, layer STRING, tgttable STRING, status STRING, "
              "filesloaded INT, filesskipped INT, rowsloaded BIGINT, errormessage STRING, "
              "starttime TIMESTAMP, endtime TIMESTAMP")
    row = [(run_id, JOBGRP, "PD", view_name, status, None, None, rows_loaded, error,
            start, datetime.now())]
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(RUNLOG_TBL)

# COMMAND ----------

def process_config(cfg):
    start = datetime.now()
    run_id = start.strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]
    work_table = f"{cfg.ctlgname}.{cfg.prcssngdbname}.{cfg.stgntblname}"   # pd_stage
    real_table = f"{cfg.ctlgname}.{cfg.stgndbname}.{cfg.stgntblname}"      # pd_analytics
    view_name = f"{cfg.ctlgname}.{cfg.dbname}.{cfg.tblname}"               # pd_reporting
    rows = None
    try:
        check_dependencies(cfg)

        result = run_script(cfg).withColumn("_pd_run_id", F.lit(run_id)) \
                                 .withColumn("_pd_load_ts", F.current_timestamp())

        # working table: result of this run only
        result.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(work_table)
        staged = spark.table(work_table)
        rows = staged.count()
        print(f"Script returned {rows} rows -> {work_table}")

        if rows == 0 and (cfg.loadtype or "overwrite").lower() == "overwrite":
            raise Exception("Script returned 0 rows on a full load. Stopped to protect the existing table.")

        load_table(cfg, staged, real_table)
        refresh_view(view_name, real_table)
        print(f"Loaded {real_table} ({cfg.loadtype}) and refreshed view {view_name}")

        log_run(run_id, view_name, "SUCCESS", rows, None, start)
        return "SUCCESS"

    except Exception as e:
        log_run(run_id, view_name, "FAILED", rows, str(e)[:1000], start)
        print(f"{view_name}: FAILED: {e}")
        return "FAILED"

# COMMAND ----------

configs = (spark.table(CONFIG_TBL)
           .filter((F.col("jobgrp") == JOBGRP)
                   & (F.col("ctlgname") == ENV)
                   & (F.lower(F.col("tskactvflg")) == "y"))
           .collect())
if TBLNAME:
    configs = [c for c in configs if c.tblname == TBLNAME]
if not configs:
    raise ValueError(f"No active config rows in {CONFIG_TBL} for jobgrp = {JOBGRP}, tblname = {TBLNAME or 'any'}")

results = {f"{c.dbname}.{c.tblname}": process_config(c) for c in configs}
print(results)

display(spark.table(RUNLOG_TBL)
        .filter((F.col("jobgrp") == JOBGRP) & (F.col("layer") == "PD"))
        .orderBy(F.desc("starttime")).limit(10))

failed = [t for t, s in results.items() if s == "FAILED"]
if failed:
    raise Exception(f"PD load failed for {failed}. Check {RUNLOG_TBL}.")