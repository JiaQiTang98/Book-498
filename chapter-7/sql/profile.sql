-- A. Is the balanced report slower at the coordinator?
SYSTEM FLUSH LOGS;
SELECT
    log_comment AS run,
    count() AS runs,
    quantileExact(0.5)(query_duration_ms) AS median_ms,
    min(read_rows) AS min_rows,
    max(read_rows) AS max_rows
FROM system.query_log
WHERE type = 'QueryFinish'
    AND is_initial_query = 1
    AND event_time_microseconds >= (SELECT since FROM lab_start)
    AND log_comment IN ('ch7-90-10', 'ch7-50-50', 'ch7-early', 'ch7-two-pass')
GROUP BY run
ORDER BY run;

-- B. Where did each layout read its rows?
WITH recent AS
(
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS id
    FROM system.query_log
    WHERE type = 'QueryFinish'
        AND event_time_microseconds >= (SELECT since FROM lab_start)
        AND log_comment IN ('ch7-90-10', 'ch7-50-50')
    GROUP BY log_comment
)
SELECT
    recent.log_comment AS run,
    hostName() AS host,
    initial_query_id,
    read_rows,
    query_duration_ms
FROM clusterAllReplicas('chapter7_logs', system.query_log) AS q
GLOBAL INNER JOIN recent ON q.initial_query_id = recent.id
WHERE q.type = 'QueryFinish'
ORDER BY run, q.is_initial_query DESC, host;

-- C. How much work did the coordinator's bucket-merge processors do?
WITH requests AS
(
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS id
    FROM system.query_log
    WHERE type = 'QueryFinish'
        AND event_time_microseconds >= (SELECT since FROM lab_start)
        AND log_comment IN ('ch7-diag-90-10', 'ch7-diag-50-50', 'ch7-diag-early')
    GROUP BY log_comment
)
SELECT requests.log_comment AS run, name, count() AS instances,
    sum(elapsed_us) AS elapsed_us
FROM system.processors_profile_log AS p
INNER JOIN requests ON p.initial_query_id = requests.id
WHERE p.name = 'MergingAggregatedBucketTransform'
GROUP BY run, name
ORDER BY run;

-- D. Which aggregation paths did the shards use?
WITH requests AS
(
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS id
    FROM system.query_log
    WHERE type = 'QueryFinish'
        AND event_time_microseconds >= (SELECT since FROM lab_start)
        AND log_comment IN ('ch7-diag-90-10', 'ch7-diag-50-50', 'ch7-diag-early')
    GROUP BY log_comment
)
SELECT
    requests.log_comment AS run,
    hostName() AS host,
    q.ProfileEvents['AggregationConvertedToTwoLevel'] AS converted,
    q.ProfileEvents['AggregationHashTablesInitializedAsTwoLevel'] AS started_two_level,
    formatReadableSize(q.ProfileEvents['NetworkReceiveBytes']) AS received
FROM clusterAllReplicas('chapter7_logs', system.query_log) AS q
GLOBAL INNER JOIN requests ON q.initial_query_id = requests.id
WHERE q.type = 'QueryFinish'
ORDER BY run, q.is_initial_query DESC, host;

-- E. What did the servers log about the aggregation path?
-- Compare one numbered bucket, the unbucketed merge, and the shard paths.
WITH requests AS
(
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS id
    FROM system.query_log
    WHERE type = 'QueryFinish'
        AND event_time_microseconds >= (SELECT since FROM lab_start)
        AND log_comment IN ('ch7-diag-90-10', 'ch7-diag-50-50', 'ch7-diag-early')
    GROUP BY log_comment
),
query_ids AS
(
    SELECT requests.log_comment AS run, q.query_id AS id
    FROM clusterAllReplicas('chapter7_logs', system.query_log) AS q
    GLOBAL INNER JOIN requests ON q.initial_query_id = requests.id
    WHERE q.type = 'QueryFinish'
)
SELECT query_ids.run AS run, hostName() AS host, t.logger_name, t.message
FROM clusterAllReplicas('chapter7_logs', system.text_log) AS t
GLOBAL INNER JOIN query_ids ON t.query_id = query_ids.id
WHERE t.message LIKE 'Converting aggregation data to two-level%'
    OR t.message LIKE 'Use parallel hash-partition merge for single level%'
    OR t.message IN
       (
           'Merging partially aggregated blocks (bucket = -1).',
           'Merging partially aggregated blocks (bucket = 0).'
       )
GROUP BY run, host, t.logger_name, t.message
ORDER BY run, host;

-- To inspect a complete local text log, replace the example ID with a
-- coordinator initial_query_id from B (or a query_id from system.query_log):
-- SELECT event_time_microseconds, level, logger_name, message
-- FROM system.text_log
-- WHERE query_id = 'replace-with-the-query-id'
-- ORDER BY event_time_microseconds;
