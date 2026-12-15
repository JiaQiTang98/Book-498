-- Copy one block at a time in the same coordinator session.

-- 7.18  A. Expect 5 runs per group. Never repeat a timing batch to refresh logs.
SYSTEM FLUSH LOGS;
SELECT run, count() AS runs,
       quantileExact(0.5)(ms) AS median_ms,
       min(read_rows) AS min_rows, max(read_rows) AS max_rows
FROM timed_runs
WHERE finished >= (SELECT since FROM lab_start)
GROUP BY run ORDER BY run;

-- 7.19  Inspect the MergeTree primary index.
EXPLAIN PLAN indexes = 1
SELECT * FROM day_mt
SETTINGS use_skip_indexes_on_data_read = 0;

-- 7.20  Compare reader output with aggregation input. Both should be 50,000.
EXPLAIN ANALYZE indexes = 0, description = 0
SELECT * FROM day_small;

-- 7.21  Find the reader in the pipeline.
EXPLAIN PIPELINE SELECT * FROM day_small;

-- 7.22  B. 10 rows here, 15 after 7.25b. Pick one ch7-small ID for C.
SELECT run, left(query_id, 8) AS id, ms, read_rows,
       skipped, candidates, opened, gets, s3_bytes,
       requested_cache, metadata_hits
FROM timed_runs
WHERE finished >= (SELECT since FROM lab_start)
ORDER BY run, finished;

-- 7.23  C. Match the ID from B. Expect 50,000 output rows per request.
SELECT r.run, left(r.query_id, 8) AS id, r.ms,
       sum(p.elapsed_us) AS work_us,
       sum(p.output_rows) AS out_rows
FROM system.processors_profile_log AS p
INNER JOIN timed_runs AS r ON p.query_id = r.query_id
WHERE r.finished >= (SELECT since FROM lab_start)
  AND (p.name = 'ReadFromObjectStorage'
       OR startsWith(p.name, 'MergeTreeSelect'))
GROUP BY r.run, r.query_id, r.ms, r.finished
ORDER BY r.run, r.finished;

-- 7.24  D. Count rows per data file for July 15. Continue at 7.25a in steps.sql.
SELECT layout, count() AS files,
       min(n) AS min_rows, max(n) AS max_rows, sum(n) AS total
FROM
(
    SELECT 'small' AS layout, _path, count() AS n
    FROM lake_small WHERE EventDate = '2013-07-15' GROUP BY _path
    UNION ALL
    SELECT 'compact' AS layout, _path, count() AS n
    FROM lake_compact WHERE EventDate = '2013-07-15' GROUP BY _path
)
GROUP BY layout ORDER BY layout;
