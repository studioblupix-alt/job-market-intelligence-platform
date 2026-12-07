-- PASTE HERE: INSERT rows into jobconfig.dimprcsddatajobconfg for NYC 311 (PD load)
--   row 1: nyc_311_request
--   row 2: nyc_311_kpi (dependson the request job group)
-- Use a placeholder like <your-email> for sendemailto before committing.
-- NYC 311 PD config: two PD tables built by the PD handler
--   nyc_311_summary -> pd_reporting.nyc_311      (one row per request, from nyc_311_request.py)
--   nyc_311_kpi     -> pd_reporting.nyc_311_kpi  (daily KPI aggregates, from nyc_311_kpi.py)
-- Rerunnable: deletes the existing rows first, then inserts them again.

DELETE FROM dev.jobconfig.dimprcsddatajobconfg
WHERE jobgrp IN ('nyc_311_summary', 'nyc_311_kpi');

INSERT INTO dev.jobconfig.dimprcsddatajobconfg (
  jobgrp, ctlgname, stgndbname, stgntblname, prcssngdbname, dbname, tblname, loadtype,
  prikeys, partitioncols, scriptpath, sparkparms,
  sendemailto, dependson, runif, nbookpath, tskmaxretries, tsktimeoutseconds, emailntfctnlvl,
  dpndnttblrfrshcheck, tskactvflg, dwhcdate, dwhudate
) VALUES
(
  'nyc_311_summary', 'dev', 'pd_analytics', 'nyc_311', 'pd_stage', 'pd_reporting', 'nyc_311', 'full',
  'unique_key', NULL,
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/projects/nyc311/transformation/nyc_311_request.py'),
  NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/pd/process_handler_pd_load'),
  1, 3600, 'failure',
  'N', 'y', current_timestamp(), current_timestamp()
),
(
  'nyc_311_kpi', 'dev', 'pd_analytics', 'nyc_311_kpi', 'pd_stage', 'pd_reporting', 'nyc_311_kpi', 'full',
  'created_dt,borough,complaint_group,agency', NULL,
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/projects/nyc311/transformation/nyc_311_kpi.py'),
  NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/pd/process_handler_pd_load'),
  1, 3600, 'failure',
  'N', 'y', current_timestamp(), current_timestamp()
);
