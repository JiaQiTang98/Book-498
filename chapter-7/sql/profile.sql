-- Copy one block at a time in the same coordinator session.

-- 7.18  Compare five timings per table. Repeat this block to refresh logs.
SYSTEM FLUSH LOGS;
SELECT run, count() AS runs,
       quantileExact(0.5)(ms) AS median_ms,
       min(read_rows) AS min_rows, max(read_rows) AS max_rows
FROM timed_runs
WHERE finished >= (SELECT since FROM lab_start)
GROUP BY run ORDER BY run;

-- 7.19  Why did MergeTree scan 57,344 rows? Find Granules in the plan.
EXPLAIN PLAN indexes = 1
SELECT * FROM day_mt
SETTINGS use_skip_indexes_on_data_read = 0;

-- 7.20  Compare reader output with aggregation input. Both should be 50,000.
EXPLAIN ANALYZE indexes = 0, description = 0
SELECT * FROM day_small;

-- 7.21  Find the reader name. The multiplier counts instances, not files.
EXPLAIN PIPELINE SELECT * FROM day_small;

-- 7.22  Pick a ch7-small ID. Compare opened, gets, requested_cache and metadata_hits.
SELECT run, left(query_id, 8) AS id, ms, read_rows,
       skipped, candidates, opened, gets, s3_bytes,
       requested_cache, metadata_hits
FROM timed_runs
WHERE finished >= (SELECT since FROM lab_start)
ORDER BY run, finished;

-- 7.23  Find that ID again. Compare reader work in microseconds with elapsed milliseconds.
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

-- 7.24  Check the two layouts. Continue with 7.25a in steps.sql.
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
