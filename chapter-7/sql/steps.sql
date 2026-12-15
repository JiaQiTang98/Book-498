-- Copy one block at a time in the same coordinator session.

-- 7.15  Once. Keep this session open. Check actual metadata cache hits in 7.22.
SET max_threads = 2, use_query_cache = 0,
    use_query_condition_cache = 0, enable_filesystem_cache = 0,
    use_iceberg_metadata_files_cache = 0,
    use_iceberg_partition_pruning = 1, log_processors_profiles = 1;
CREATE TEMPORARY TABLE lab_start ENGINE = Memory AS
SELECT now64(6) AS since;
CREATE TEMPORARY TABLE expected_report ENGINE = Memory AS
SELECT * FROM day_mt;
SELECT * FROM expected_report ORDER BY CounterID LIMIT 5;

-- 7.16  Once. Expect 1.
SELECT
    (SELECT arraySort(groupArray(tuple(*))) FROM expected_report)
    = (SELECT arraySort(groupArray(tuple(*))) FROM day_small)
    AS same_report;

-- 7.17  Paste all five pairs ONCE. Then run 7.18 in profile.sql.
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;
SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;

SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;

SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;
SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;

SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;

SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;
SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;

-- 7.25a  After 7.24. Run once and expect 1.
SELECT
    (SELECT arraySort(groupArray(tuple(*))) FROM expected_report)
    = (SELECT arraySort(groupArray(tuple(*))) FROM day_compact)
    AS same_report;

-- 7.25b  Only after 7.25a returns 1. Paste all five statements ONCE.
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;

-- 7.25c  Show the final comparison. NULL flags a value that varied across runs.
SYSTEM FLUSH LOGS;
SELECT run, count() AS runs, quantileExact(0.5)(ms) AS median_ms,
       if(min(r.read_rows) = max(r.read_rows),
          min(r.read_rows), NULL) AS read_rows,
       if(min(r.opened) = max(r.opened),
          min(r.opened), NULL) AS opened,
       if(min(r.s3_bytes) = max(r.s3_bytes),
          min(r.s3_bytes), NULL) AS s3_bytes
FROM timed_runs AS r
WHERE finished >= (SELECT since FROM lab_start)
GROUP BY run
ORDER BY indexOf(['ch7-mt', 'ch7-small', 'ch7-compact'], run);
