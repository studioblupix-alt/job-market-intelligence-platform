# Databricks notebook source
# MAGIC %md
# MAGIC # process_handler_csv_load (RD layer)
# MAGIC
# MAGIC Production pattern: **real table in the landing schema, business view in the RD schema.**
# MAGIC
# MAGIC ```
# MAGIC CSV file  ->  <ctlgname>.<stgndbname>.<stgntblname>   real Delta table (all loads, audit columns)
# MAGIC                 e.g. dev.lz_raw.sales_data
# MAGIC           ->  <ctlgname>.<dbname>.<tblname>           business view on top of the table
# MAGIC                 e.g. dev.rd_azure.sales_data
# MAGIC ```
# MAGIC
# MAGIC Parameters (passed by the job): **env**, **jobgrp**, **tblname** (empty = all rows in the job group).
# MAGIC
# MAGIC For each active config row:
# MAGIC 1. List files in `adlsfileloc` matching `adlsfilepttrn`, oldest first.
# MAGIC 2. Skip files already loaded (name + size in `fileprocessinglog`), move them to `archive/_already_loaded/`.
# MAGIC 3. Read each new file (all columns as text unless `inferschema = 'Y'`), add audit columns.
# MAGIC 4. Load it into the real table using `loadtype` (append, merge or overwrite).
# MAGIC 5. Log the file, then move it to `adlsarchloc/<date>/`.
# MAGIC 6. Create or refresh the business view.
# MAGIC 7. Write one row to `jobrunlog`. No new files = NO_NEW_FILES, and the job still succeeds.

# COMMAND ----------

import fnmatch
import re
import uuid
from datetime import datetime
from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("jobgrp", "sales_data_ingestion")
dbutils.widgets.text("tblname", "")
ENV = dbutils.widgets.get("env").strip().lower()
JOBGRP = dbutils.widgets.get("jobgrp").strip()
TBLNAME = dbutils.widgets.get("tblname").strip()

if ENV not in ("dev", "qa", "prd"):
    raise ValueError(f"env must be dev, qa or prd, not '{ENV}'")
if not JOBGRP:
    raise ValueError("Parameter 'jobgrp' is required, e.g. sales_data_ingestion")

CONFIG_TBL = f"{ENV}.jobconfig.dimcsvjobconfg"
RUNLOG_TBL = f"{ENV}.jobconfig.jobrunlog"
FILELOG_TBL = f"{ENV}.jobconfig.fileprocessinglog"
print(f"Environment: {ENV} | Job group: {JOBGRP} | Table: {TBLNAME or 'all'}")

# COMMAND ----------

def is_y(value):
    return (value or "").strip().upper() == "Y"


def clean_column_names(df):
    """Lowercase; spaces and symbols become underscores, so Delta accepts the names."""
    for old in df.columns:
        new = re.sub(r"[^0-9a-zA-Z_]+", "_", old.strip()).strip("_").lower()
        if new != old:
            df = df.withColumnRenamed(old, new)
    return df


def list_landing_files(cfg):
    try:
        entries = dbutils.fs.ls(cfg.adlsfileloc)
    except Exception:
        return []
    files = [e for e in entries
             if not e.name.endswith("/") and fnmatch.fnmatch(e.name, cfg.adlsfilepttrn)]
    return sorted(files, key=lambda e: (getattr(e, "modificationTime", 0), e.name))


def loaded_before(view_name):
    rows = (spark.table(FILELOG_TBL)
            .filter((F.col("jobgrp") == JOBGRP) & (F.col("tgttable") == view_name))
            .select("filename", "filesize").collect())
    return {(r.filename, r.filesize) for r in rows}


def object_type(full_name):
    """'VIEW', 'MANAGED', 'EXTERNAL', or None if it doesn't exist."""
    catalog, schema, name = full_name.split(".")
    rows = spark.sql(f"""
        SELECT table_type FROM {catalog}.information_schema.tables
        WHERE table_schema = '{schema}' AND table_name = '{name}'
    """).collect()
    return rows[0].table_type if rows else None


def read_csv(cfg, path, run_id):
    reader = (spark.read.format("csv")
              .option("header", "true")
              .option("delimiter", cfg.delmtr or ",")
              .option("quote", cfg.qtchar or '"')
              .option("inferSchema", "true" if is_y(cfg.inferschema) else "false"))
    if cfg.escchar:
        reader = reader.option("escape", cfg.escchar)

    df = clean_column_names(reader.load(path))
    if cfg.rdfilter:
        df = df.filter(cfg.rdfilter)
    if is_y(cfg.nulltoblankflg):
        df = df.na.fill("")
    if is_y(cfg.audtcolumnsflg):
        df = (df.withColumn("_src_file_name", F.col("_metadata.file_name"))
                .withColumn("_run_id", F.lit(run_id))
                .withColumn("_load_ts", F.current_timestamp()))
    return df


def load_table(cfg, df, data_table):
    """Load the file into the real Delta table."""
    load_type = (cfg.loadtype or "append").strip().lower()
    partition_cols = [c.strip() for c in (cfg.partitioncols or "").split(",") if c.strip()]
    exists = spark.catalog.tableExists(data_table)

    if load_type == "merge" and exists:
        keys = [k.strip() for k in cfg.prikeys.split(",")]
        df.dropDuplicates(keys).createOrReplaceTempView("_rd_merge_src")
        on_clause = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        spark.sql(f"""
            MERGE INTO {data_table} t USING _rd_merge_src s ON {on_clause}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        return

    mode = "overwrite" if load_type == "overwrite" else "append"
    writer = df.write.mode(mode)
    if is_y(cfg.schemaevolution):
        writer = writer.option("mergeSchema", "true")
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    if partition_cols and not exists:
        writer = writer.partitionBy(*partition_cols)
    writer.saveAsTable(data_table)


def refresh_business_view(view_name, data_table):
    """Create or refresh the business view on top of the real table."""
    if object_type(data_table) is None:
        return False
    existing = object_type(view_name)
    if existing and existing != "VIEW":
        raise Exception(f"{view_name} exists as a {existing} table, not a view. "
                        f"Move or drop it before the framework can create the business view.")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {view_name}
        COMMENT 'Business view on {data_table}, maintained by process_handler_csv_load'
        AS SELECT * FROM {data_table}
    """)
    return True


def move_file(path, dest_dir, dest_name):
    dbutils.fs.mkdirs(dest_dir)
    dest = dest_dir.rstrip("/") + "/" + dest_name
    dbutils.fs.mv(path, dest)
    return dest


def log_run(run_id, view_name, status, files_loaded, files_skipped, rows_loaded, error, start):
    schema = ("runid STRING, jobgrp STRING, layer STRING, tgttable STRING, status STRING, "
              "filesloaded INT, filesskipped INT, rowsloaded BIGINT, errormessage STRING, "
              "starttime TIMESTAMP, endtime TIMESTAMP")
    row = [(run_id, JOBGRP, "RD", view_name, status, files_loaded, files_skipped,
            rows_loaded, error, start, datetime.now())]
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(RUNLOG_TBL)


def log_file(view_name, f, rows, run_id, archived_path):
    schema = ("jobgrp STRING, tgttable STRING, filename STRING, filesize BIGINT, "
              "rowsloaded BIGINT, runid STRING, archivedpath STRING, processedtime TIMESTAMP")
    row = [(JOBGRP, view_name, f.name, f.size, rows, run_id, archived_path, datetime.now())]
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(FILELOG_TBL)

# COMMAND ----------

def process_config(cfg):
    start = datetime.now()
    run_id = start.strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]
    today = start.strftime("%Y%m%d")
    data_table = f"{cfg.ctlgname}.{cfg.stgndbname}.{cfg.stgntblname}"   # real table
    view_name = f"{cfg.ctlgname}.{cfg.dbname}.{cfg.tblname}"            # business view
    files_loaded = files_skipped = rows_total = 0

    try:
        done_before = loaded_before(view_name)
        new_files = []
        for f in list_landing_files(cfg):
            if (f.name, f.size) in done_before:
                move_file(f.path, f"{cfg.adlsarchloc.rstrip('/')}/_already_loaded/{today}",
                          f"{run_id}_{f.name}")
                files_skipped += 1
                print(f"Skipped, already loaded before: {f.name}")
            else:
                new_files.append(f)

        for f in new_files:   # one file at a time, oldest first
            df = read_csv(cfg, f.path, run_id)
            rows = df.count()
            load_table(cfg, df, data_table)

            archive_dir = f"{cfg.adlsarchloc.rstrip('/')}/{today}"
            log_file(view_name, f, rows, run_id, f"{archive_dir}/{f.name}")   # log first, then move
            move_file(f.path, archive_dir, f.name)

            files_loaded += 1
            rows_total += rows
            print(f"Loaded {rows} rows from {f.name} into {data_table}")

        if refresh_business_view(view_name, data_table):
            print(f"Business view ready: {view_name} -> {data_table}")

        status = "SUCCESS" if files_loaded else "NO_NEW_FILES"
        log_run(run_id, view_name, status, files_loaded, files_skipped, rows_total, None, start)
        if not files_loaded:
            print(f"{view_name}: no new files. Run completes successfully.")
        return status

    except Exception as e:
        log_run(run_id, view_name, "FAILED", files_loaded, files_skipped, rows_total,
                str(e)[:1000], start)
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
        .filter((F.col("jobgrp") == JOBGRP) & (F.col("layer") == "RD"))
        .orderBy(F.desc("starttime")).limit(10))

failed = [t for t, s in results.items() if s == "FAILED"]
if failed:
    raise Exception(f"RD load failed for {failed}. Check {RUNLOG_TBL}.")