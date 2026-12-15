-- Copy one block at a time in the same coordinator session.

-- 7.15  Once. Keep this session open.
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

-- 7.17  Five pairs. Reverse the order in rounds 2 and 4. Continue with 7.18 in profile.sql.
SELECT * FROM day_mt
SETTINGS log_comment = 'ch7-mt' FORMAT Null;

SELECT * FROM day_small
SETTINGS log_comment = 'ch7-small' FORMAT Null;

-- 7.25a  After 7.24. Run once and expect 1.
SELECT
    (SELECT arraySort(groupArray(tuple(*))) FROM expected_report)
    = (SELECT arraySort(groupArray(tuple(*))) FROM day_compact)
    AS same_report;

-- 7.25b  Five times. Repeat 7.18, 7.22 and 7.23 in profile.sql.
SELECT * FROM day_compact
SETTINGS log_comment = 'ch7-compact' FORMAT Null;
