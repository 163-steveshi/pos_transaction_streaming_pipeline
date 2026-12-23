-- use catalog dbs_external_another;
-- use schema bronze;
-- create anexternal location if needed
create or refresh streaming table raw_customers_sltl
--sets a table property (metadata) on the table for later organizting
tblproperties('quality'='bronze')
as 
select *,  current_timestamp() AS ingestion_time 
FROM STREAM read_files(
  's3://spark-read-study-bucket/pos_transaction_customer/',
  format => 'csv',
  header => true
);

-- DLT automatically manages the schema location and checkpoints for you, so manually specifying cloudFiles.schemaLocation is usually unnecessary unless you have a specific override requirement.
--legacy
-- select *,  current_timestamp() AS ingestion_time from cloud_files(
--     's3://spark-read-study-bucket/pos_transaction_customer/',
--     'csv',
--     map('header','true', 'cloudFiles.useS3NativeFileSystem','false', 'cloudFiles.schemaLocation','s3://spark-read-study-bucket/pos_transaction_customer/schema')
-- );