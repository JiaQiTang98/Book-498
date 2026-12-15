-- In one chapter7 client, copy one numbered block at a time.
-- 在同一个客户端中，每次运行一个编号的代码。

-- 7.2  Compare the saved reports / 核对历史查询
SELECT engine, count() AS runs,
       medianExact(ms) AS median_ms,
       min(read_rows) AS lo, max(read_rows) AS hi,
       medianExact(result_rows) AS sites
FROM history
GROUP BY engine ORDER BY engine DESC;

-- 7.3  Find a finished request / 查询完成记录
SELECT sleep(0.15)
SETTINGS log_comment = 'case-pause', log_processors_profiles = 1;
SYSTEM FLUSH LOGS;
CREATE TEMPORARY TABLE probe ENGINE = Memory AS
SELECT query_id, query_duration_ms AS ms,
       ProfileEvents['QueryAnalysisMicroseconds'] AS analysis_us
FROM system.query_log
WHERE type = 'QueryFinish' AND log_comment = 'case-pause'
ORDER BY event_time_microseconds DESC LIMIT 1;
SELECT * FROM probe;

-- 7.4  Match the processors / 查看处理器
SELECT name, elapsed_us AS run_us,
       input_wait_elapsed_us AS wait_in_us,
       output_wait_elapsed_us AS wait_out_us
FROM system.processors_profile_log
WHERE query_id = (SELECT query_id FROM probe)
ORDER BY run_us DESC, name;

-- 7.5  Check aggregation / 比较聚合耗时
SELECT engine, medianExact(readers_rows) AS to_aggregate,
       medianExact(agg_us) / 1000 AS agg_ms,
       medianExact(readers_us) / 1000 AS reader_ms
FROM history
GROUP BY engine ORDER BY engine DESC;

-- 7.6  Compare query analysis / 比较查询分析耗时
SELECT engine, medianExact(analysis_us) / 1000 AS analysis_ms,
       medianExact(ms) AS total_ms
FROM history
GROUP BY engine ORDER BY engine DESC;

-- 7.7  Trace the first request / 追踪第一轮
SELECT query_id, ms, opened, gets, s3_B
FROM history WHERE engine = 'Iceberg' AND round_no = 1;
SELECT from_start_us / 1000 AS at_ms, stage, object_size_B
FROM raw_ch6_timeline ORDER BY from_start_us;
SELECT medianExact(to_parquet_us) / 1000 AS first_file_ms
FROM history WHERE engine = 'Iceberg';

-- 7.8  Compare cache settings / 对照缓存设置
SELECT cache_on, count() AS runs,
       medianExact(opened) AS files, medianExact(gets) AS requests,
       medianExact(meta_hits) AS hits,
       quantileExactInclusive(0.5)(ms) AS median_ms
FROM cache_test WHERE round_no > 0
GROUP BY cache_on ORDER BY cache_on;

-- 7.9  Check both complete reports / 校验两份完整日报
SET max_threads = 2, use_query_cache = 0,
    use_query_condition_cache = 0, enable_filesystem_cache = 0,
    use_iceberg_metadata_files_cache = 1,
    use_iceberg_partition_pruning = 1, log_processors_profiles = 1;
CREATE TEMPORARY TABLE lab_start ENGINE = Memory AS
SELECT now64(6) AS since;
CREATE TEMPORARY TABLE expected_report ENGINE = Memory AS
SELECT * FROM day_mt;
SELECT * FROM expected_report ORDER BY CounterID LIMIT 5;
WITH (SELECT arraySort(groupArray(tuple(*)))
      FROM expected_report) AS baseline
SELECT baseline = (SELECT arraySort(groupArray(tuple(*)))
                   FROM day_small) AS small_ok,
       baseline = (SELECT arraySort(groupArray(tuple(*)))
                   FROM day_compact) AS compact_ok;

-- 7.10  Check the primary index / 核对主键索引
EXPLAIN PLAN indexes = 1
SELECT * FROM day_mt
SETTINGS use_skip_indexes_on_data_read = 0;

-- 7.11  Follow local rows / 追踪本地表行数
EXPLAIN ANALYZE indexes = 0, description = 0
SELECT * FROM day_mt;

-- 7.12  Find the object reader / 找到读取处理器
EXPLAIN PIPELINE SELECT * FROM day_small;

-- 7.13  Follow Iceberg rows / 追踪 Iceberg 行数
EXPLAIN ANALYZE indexes = 0, description = 0
SELECT * FROM day_small;

-- 7.14  Count files by path / 按路径统计文件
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

-- 7.15  Six rounds. Run the whole block ONCE. / 六轮计时，整段只运行一次
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;
SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;

SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;

SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;

SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;
SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;

SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;
SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;

SELECT * FROM day_compact SETTINGS log_comment='ch7-compact' FORMAT Null;
SELECT * FROM day_small SETTINGS log_comment='ch7-small' FORMAT Null;
SELECT * FROM day_mt SETTINGS log_comment='ch7-mt' FORMAT Null;

-- 7.16  Summarize all three layouts / 汇总三组计时
SYSTEM FLUSH LOGS;
SELECT run, count() AS runs,
       quantileExactInclusive(0.5)(ms) AS median_ms,
       min(read_rows) AS lo, max(read_rows) AS hi,
       min(opened) AS min_files, max(opened) AS max_files,
       medianExact(s3_bytes) AS bytes_s3
FROM timed_runs
WHERE finished >= (SELECT since FROM lab_start)
GROUP BY run ORDER BY run DESC;

-- 7.17  Match work to each query ID / 按请求核对处理器
SELECT r.run, left(r.query_id, 8) AS id, r.ms,
       r.opened, r.gets, r.metadata_hits,
       sum(p.output_rows) AS out_rows, sum(p.elapsed_us) AS work_us
FROM timed_runs AS r
INNER JOIN system.processors_profile_log AS p
    ON r.query_id = p.query_id
WHERE r.finished >= (SELECT since FROM lab_start)
  AND (p.name = 'ReadFromObjectStorage'
       OR startsWith(p.name, 'MergeTreeSelect'))
GROUP BY r.run, r.query_id, r.ms, r.finished,
         r.opened, r.gets, r.metadata_hits
ORDER BY r.run DESC, r.finished;
