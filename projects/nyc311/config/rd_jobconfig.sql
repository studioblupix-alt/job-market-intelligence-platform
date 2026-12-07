-- NYC 311 RD config: loads weekly CSVs from the inbound Volume into lz_raw.nyc_311 (view: rd_azure.nyc_311)
-- Rerunnable: deletes the existing row first, then inserts it again.

DELETE FROM dev.jobconfig.dimcsvjobconfg
WHERE jobgrp = 'nyc_311_ingestion';

INSERT INTO dev.jobconfig.dimcsvjobconfg (
  jobgrp, ctlgname, stgndbname, stgntblname, prcssngdbname, dbname, tblname, loadtype,
  delmtr, qtchar, escchar, prikeys, partitioncols,
  adlsfileloc, adlsfilepttrn, adlsarchloc,
  seqfileprcssngflg, audtcolumnsflg, nulltoblankflg, inferschema, schemaevolution, rdfilter,
  sendemailto, dependson, runif, nbookpath, tskmaxretries, tsktimeoutseconds, emailntfctnlvl,
  tskactvflg, dwhcdate, dwhudate
) VALUES (
  'nyc_311_ingestion', 'dev', 'lz_raw', 'nyc_311', NULL, 'rd_azure', 'nyc_311', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/workspace/nyc311/inbound', 'nyc_311_requests_*.csv', '/Volumes/workspace/nyc311/archive',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
);
