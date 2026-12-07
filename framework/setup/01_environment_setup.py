# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Environment setup
# MAGIC
# MAGIC Creates everything the framework needs before any job runs. Every cell is safe to rerun.
# MAGIC
# MAGIC | Cell | What it does |
# MAGIC |---|---|
# MAGIC | 1 | Creates the catalog(s) in `ENVS` with the framework schemas and landing volumes |
# MAGIC | 2 | Creates the config and log tables used by the RD and PD handlers |
# MAGIC | 3 | Shows the result |
# MAGIC
# MAGIC After this, load each project's config rows (for example `projects/nyc311/config/`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 1: Catalogs, schemas and volumes

# COMMAND ----------

ENVS = ["dev"]   # add "qa" or "prd" here to create more environments

SCHEMAS = {
    "jobconfig":    "Framework config and log tables",
    "lz_raw":       "Landing: inbound and archive file volumes, plus RD staging tables",
    "rd_azure":     "Raw layer: data as received, append-only, with audit columns",
    "pd_stage":     "PD working area: staging tables for transformations",
    "pd_analytics": "Processed tables: typed, deduplicated, business rules applied",
    "pd_reporting": "Views for BI and reports, on top of pd_analytics",
}

for env in ENVS:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {env} COMMENT '{env} environment'")
    for schema, comment in SCHEMAS.items():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {env}.{schema} COMMENT '{comment}'")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {env}.lz_raw.inbound COMMENT 'New source files land here'")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {env}.lz_raw.archive COMMENT 'Processed files move here, by date'")
    print(f"{env}: catalog, schemas and volumes ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 2: Config and log tables

# COMMAND ----------

for env in ENVS:
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {env}.jobconfig.dimcsvjobconfg (
      jobgrp              STRING    COMMENT 'Job group; the job passes this as a parameter',
      ctlgname            STRING    COMMENT 'Catalog = environment',
      stgndbname          STRING    COMMENT 'Landing schema of the real RD table',
      stgntblname         STRING    COMMENT 'Real RD table',
      prcssngdbname       STRING    COMMENT 'Not used for RD',
      dbname              STRING    COMMENT 'Schema of the RD business view',
      tblname             STRING    COMMENT 'RD business view',
      loadtype            STRING    COMMENT 'append, overwrite or merge',
      delmtr              STRING    COMMENT 'CSV delimiter',
      qtchar              STRING    COMMENT 'CSV quote character',
      escchar             STRING    COMMENT 'CSV escape character',
      prikeys             STRING    COMMENT 'Comma-separated keys, for merge',
      partitioncols       STRING    COMMENT 'Comma-separated partition columns',
      adlsfileloc         STRING    COMMENT 'Landing folder',
      adlsfilepttrn       STRING    COMMENT 'File name pattern',
      adlsarchloc         STRING    COMMENT 'Archive folder',
      seqfileprcssngflg   STRING    COMMENT 'Y = load files one by one, oldest first',
      audtcolumnsflg      STRING    COMMENT 'Y = add audit columns',
      nulltoblankflg      STRING    COMMENT 'Y = replace NULL text with blank',
      inferschema         STRING    COMMENT 'Y = infer types; N = all columns as STRING',
      schemaevolution     STRING    COMMENT 'Y = allow new columns',
      rdfilter            STRING    COMMENT 'Optional SQL filter applied before loading RD',
      sendemailto         STRING    COMMENT 'Alert email',
      dependson           STRING    COMMENT 'Job group this job waits for',
      runif               STRING    COMMENT 'ALL_SUCCESS etc.',
      nbookpath           STRING    COMMENT 'Handler notebook the job runs',
      tskmaxretries       INT,
      tsktimeoutseconds   INT,
      emailntfctnlvl      STRING    COMMENT 'failure, success or all',
      tskactvflg          STRING    COMMENT 'y = active',
      dwhcdate            TIMESTAMP,
      dwhudate            TIMESTAMP
    )""")

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {env}.jobconfig.dimprcsddatajobconfg (
      jobgrp              STRING    COMMENT 'Job group; the job passes this as a parameter',
      ctlgname            STRING    COMMENT 'Catalog = environment',
      stgndbname          STRING    COMMENT 'Schema of the real processed table (e.g. pd_analytics)',
      stgntblname         STRING    COMMENT 'Real processed table and working table name',
      prcssngdbname       STRING    COMMENT 'Schema of the working table for each run (e.g. pd_stage)',
      dbname              STRING    COMMENT 'Schema of the published view',
      tblname             STRING    COMMENT 'Published view name',
      loadtype            STRING    COMMENT 'overwrite (full load), append or merge',
      prikeys             STRING    COMMENT 'Comma-separated keys, for merge',
      partitioncols       STRING,
      scriptpath          STRING    COMMENT '.sql or .py file with the transformation logic',
      sparkparms          STRING    COMMENT 'Optional key=value parameters for the script',
      sendemailto         STRING,
      dependson           STRING    COMMENT 'Job group that must finish first (e.g. the RD job)',
      runif               STRING,
      nbookpath           STRING    COMMENT 'PD handler notebook',
      tskmaxretries       INT,
      tsktimeoutseconds   INT,
      emailntfctnlvl      STRING,
      dpndnttblrfrshcheck STRING    COMMENT 'Y = check dependson tables ran successfully today',
      tskactvflg          STRING,
      dwhcdate            TIMESTAMP,
      dwhudate            TIMESTAMP
    )""")

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {env}.jobconfig.jobrunlog (
      runid          STRING,
      jobgrp         STRING,
      layer          STRING     COMMENT 'RD or PD',
      tgttable       STRING,
      status         STRING     COMMENT 'SUCCESS, NO_NEW_FILES or FAILED',
      filesloaded    INT,
      filesskipped   INT,
      rowsloaded     BIGINT,
      errormessage   STRING,
      starttime      TIMESTAMP,
      endtime        TIMESTAMP
    )""")

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {env}.jobconfig.fileprocessinglog (
      jobgrp         STRING,
      tgttable       STRING,
      filename       STRING,
      filesize       BIGINT,
      rowsloaded     BIGINT,
      runid          STRING,
      archivedpath   STRING,
      processedtime  TIMESTAMP
    )""")
    print(f"{env}: config and log tables ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 3: Check the result

# COMMAND ----------

for env in ENVS:
    display(spark.sql(f"SHOW SCHEMAS IN {env}"))
    display(spark.sql(f"SHOW TABLES IN {env}.jobconfig"))
