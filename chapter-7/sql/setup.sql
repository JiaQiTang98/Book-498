CREATE DATABASE IF NOT EXISTS chapter7;
USE chapter7;
-- Initialize both Iceberg tables with the metadata file cache enabled.
-- 7.15 changes the query setting later. Check actual hits in 7.22.
SET use_iceberg_metadata_files_cache = 1;
SET allow_insert_into_iceberg = 1, max_threads = 1, max_insert_threads = 1;
CREATE OR REPLACE TABLE native_hits
(
    EventDate Date32,
    CounterID Int32,
    UserID Int64
)
ENGINE = MergeTree
ORDER BY (EventDate, CounterID, UserID)
SETTINGS index_granularity = 8192;

INSERT INTO native_hits
SELECT toDate32('2013-07-01') + toInt32([2,8,14,20,28,30][1 + intDiv(number,50000)]),
       toInt32(cityHash64(number, 17) % 1000),
       toInt64(cityHash64(number, 42) % 50000)
FROM numbers(300000);

-- A read-only projection. The client applies the current session's time window.
CREATE OR REPLACE VIEW timed_runs AS
SELECT log_comment AS run, query_id, event_time_microseconds AS finished,
       query_duration_ms AS ms, read_rows,
       Settings['use_iceberg_metadata_files_cache'] AS requested_cache,
       ProfileEvents['IcebergMetadataFilesCacheHits'] AS metadata_hits,
       ProfileEvents['IcebergPartitionPrunedFiles'] AS skipped,
       ProfileEvents['IcebergMetadataReturnedObjectInfos'] AS candidates,
       ProfileEvents['ObjectStorageReadObjects'] AS opened,
       ProfileEvents['S3GetObject'] AS gets,
       ProfileEvents['ReadBufferFromS3Bytes'] AS s3_bytes
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1
  AND log_comment IN ('ch7-mt','ch7-small','ch7-compact');
