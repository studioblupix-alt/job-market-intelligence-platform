-- Practice lab RD config: one row per source table, all in one job group (one job, seven tasks).
-- Every file lands as text in lz_raw.practice_<table>, with a business view rd_raw.practice_<table>.
-- Rerunnable: deletes the existing rows first, then inserts them again.

DELETE FROM dev.jobconfig.dimcsvjobconfg
WHERE jobgrp = 'practice_lab_ingestion';

INSERT INTO dev.jobconfig.dimcsvjobconfg (
  jobgrp, ctlgname, stgndbname, stgntblname, prcssngdbname, dbname, tblname, loadtype,
  delmtr, qtchar, escchar, prikeys, partitioncols,
  adlsfileloc, adlsfilepttrn, adlsarchloc,
  seqfileprcssngflg, audtcolumnsflg, nulltoblankflg, inferschema, schemaevolution, rdfilter,
  sendemailto, dependson, runif, nbookpath, tskmaxretries, tsktimeoutseconds, emailntfctnlvl,
  tskactvflg, dwhcdate, dwhudate
) VALUES
(
  'practice_lab_ingestion', 'dev', 'lz_raw', 'practice_customers', NULL, 'rd_raw', 'practice_customers', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/dev/lz_raw/inbound/practice/customers/', 'customers_*.csv', '/Volumes/dev/lz_raw/archive/practice/customers/',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
),
(
  'practice_lab_ingestion', 'dev', 'lz_raw', 'practice_products', NULL, 'rd_raw', 'practice_products', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/dev/lz_raw/inbound/practice/products/', 'products_*.csv', '/Volumes/dev/lz_raw/archive/practice/products/',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
),
(
  'practice_lab_ingestion', 'dev', 'lz_raw', 'practice_employees', NULL, 'rd_raw', 'practice_employees', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/dev/lz_raw/inbound/practice/employees/', 'employees_*.csv', '/Volumes/dev/lz_raw/archive/practice/employees/',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
),
(
  'practice_lab_ingestion', 'dev', 'lz_raw', 'practice_orders_cdc', NULL, 'rd_raw', 'practice_orders_cdc', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/dev/lz_raw/inbound/practice/orders_cdc/', 'orders_cdc_*.csv', '/Volumes/dev/lz_raw/archive/practice/orders_cdc/',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
),
(
  'practice_lab_ingestion', 'dev', 'lz_raw', 'practice_logins', NULL, 'rd_raw', 'practice_logins', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/dev/lz_raw/inbound/practice/logins/', 'logins_*.csv', '/Volumes/dev/lz_raw/archive/practice/logins/',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
),
(
  'practice_lab_ingestion', 'dev', 'lz_raw', 'practice_security_events', NULL, 'rd_raw', 'practice_security_events', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/dev/lz_raw/inbound/practice/security_events/', 'security_events_*.csv', '/Volumes/dev/lz_raw/archive/practice/security_events/',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
),
(
  'practice_lab_ingestion', 'dev', 'lz_raw', 'practice_bookings', NULL, 'rd_raw', 'practice_bookings', 'append',
  ',', '"', NULL, NULL, NULL,
  '/Volumes/dev/lz_raw/inbound/practice/bookings/', 'bookings_*.csv', '/Volumes/dev/lz_raw/archive/practice/bookings/',
  'Y', 'Y', 'N', 'N', 'Y', NULL,
  current_user(), NULL, 'ALL_SUCCESS',
  concat('/Workspace/Users/', current_user(), '/job-market-intelligence-platform/framework/rd/process_handler_csv_load'),
  1, 3600, 'failure',
  'y', current_timestamp(), current_timestamp()
);
