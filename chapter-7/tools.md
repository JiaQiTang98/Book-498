# 7.1–7.13 · Profiling tools / 查询性能分析工具

Use one Bash or Zsh terminal. Skip the first cd if already in chapter-7. Run 7.5 before 7.6, and 7.12 before 7.13. If retrying a logged query, refresh the demo prefix from 7.1 first. Only the drawing step needs curl, Perl and internet access. Return to [7.14](README.md) when done.

在同一个 Bash 或 Zsh 终端运行。已进入 chapter-7 时略过第一个 cd。7.6 沿用 7.5 的请求，7.13 沿用 7.12 的请求。重试日志实验前，先按 7.1 更新 demo 前缀。绘图须安装 curl 和 Perl 并能联网。完成后继续 [7.14](README.zh.md)。

## 7.1  Start the cluster · 启动集群

```sh
cd chapter-7
docker compose up -d --wait
ch() { docker compose exec -T coordinator clickhouse-client "$@"; }
demo="ch7-mini-$(date +%s)"
printf '%s\n' "$demo"
ch --query 'SELECT version()'
```

## 7.2  Live query · 运行中的查询

If you see just a header, the second query may have missed the two-second window. Retry the whole block. The automatic version in `examples.py` polls for the query.

如果只看到表头，第二条查询可能错过了这两秒。可以重试整个代码块，或用 `examples.py` 自动轮询。

```sh
ch --query_id="$demo-live" --query 'SELECT sleep(2)' >/dev/null &
live_pid=$!
sleep 0.5
ch --param_id="$demo-live" <<'SQL'
SELECT round(elapsed, 2) AS elapsed_s, read_rows, memory_usage
FROM system.processes
WHERE query_id = {id:String}
FORMAT TSVWithNames
SQL
wait "$live_pid"
```

## 7.3  Query log · 完成记录

```sh
ch --query_id="$demo-log" --query 'SELECT sum(number) FROM numbers(10000)'
ch --query 'SYSTEM FLUSH LOGS'
ch --param_id="$demo-log" <<'SQL'
SELECT query_duration_ms AS ms, read_rows, read_bytes,
       result_rows, memory_usage AS memory_B
FROM system.query_log
WHERE type = 'QueryFinish' AND query_id = {id:String}
FORMAT TSVWithNames
SQL
```

## 7.4  Which processor was waiting? · 哪个处理器在等？

Compare `ExpressionTransform.run_us` with `LazyOutputFormat.wait_in_us`. Both cover the same sleep. Now compare `agg_us` in the [five Chapter 6 pairs](evidence/ch6-runs.tsv). Does visitor counting explain the 17 ms gap?

对照 `ExpressionTransform` 的 `run_us` 和 `LazyOutputFormat` 的 `wait_in_us`。这两列都包含了同一段休眠时间。再看[第 6 章的五轮记录](evidence/ch6-runs.tsv)中的 `agg_us`，统计独立访客的耗时能解释 17 ms 的差距吗？

```sh
ch --query_id="$demo-proc" --log_processors_profiles=1 \
    --query 'SELECT sleep(0.15)'
ch --query 'SYSTEM FLUSH LOGS'
ch --param_id="$demo-proc" <<'SQL'
SELECT name, elapsed_us AS run_us, input_wait_elapsed_us AS wait_in_us,
       output_wait_elapsed_us AS wait_out_us
FROM system.processors_profile_log
WHERE query_id = {id:String}
ORDER BY elapsed_us DESC, name LIMIT 4
FORMAT TSVWithNames
SQL
```

## 7.5  How much memory does an exact count need? · 精确去重需要多少内存？

The report counts distinct visitors. Here every number stands for a different visitor, so the exact count should be 3,000,000. Compare the first and last samples shown below the count. The query may keep running after the fourth sample.

日报要统计独立访客。这里用不同的数字代表不同的访客，所以查询结果应为 3,000,000。比较结果下方第一条和最后一条采样记录。第四次采样后，查询可能还在运行。

```sh
ch --query_id="$demo-distinct" --max_threads=2 --log_query_threads=1 \
    --query_metric_log_interval=20 \
    --query 'SELECT uniqExact(number) FROM numbers_mt(3000000)'
ch --query 'SYSTEM FLUSH LOGS'
ch --param_id="$demo-distinct" <<'SQL'
SELECT event_time_microseconds AS sampled_at,
       memory_usage AS memory_B, peak_memory_usage AS peak_B
FROM system.query_metric_log
WHERE query_id = {id:String}
ORDER BY event_time_microseconds LIMIT 4
FORMAT TSVWithNames
SQL
```

## 7.6  Which threads did the work? · 哪些线程参与了去重？

Use the same ID as in 7.5. Compare the two `QueryPipelineEx` rows if both appear. Their peak allocations can occur at different times.

沿用 7.5 的查询 ID。如果有两条 `QueryPipelineEx` 记录，比较它们的耗时和内存峰值。两个线程可能在不同的时刻达到峰值。

```sh
ch --param_id="$demo-distinct" <<'SQL'
SELECT thread_name, thread_id, query_duration_ms AS ms,
       peak_memory_usage AS peak_B
FROM system.query_thread_log
WHERE query_id = {id:String}
ORDER BY query_duration_ms DESC, thread_id LIMIT 4
FORMAT TSVWithNames
SQL
```

## 7.7  Distributed request · 跨节点日志

```sh
ch --query_id="$demo-remote" <<'SQL'
SELECT hostName() AS worker
FROM cluster('chapter7_workers', system.one)
ORDER BY worker FORMAT TSVWithNames
SQL
for node in coordinator shard1 shard2; do
    docker compose exec -T "$node" clickhouse-client \
        --query 'SYSTEM FLUSH LOGS'
done
ch --param_id="$demo-remote" <<'SQL'
SELECT hostName() AS host, is_initial_query AS root, query_id,
       query_duration_ms AS ms, read_rows
FROM clusterAllReplicas('chapter7_logs', system.query_log)
WHERE initial_query_id = {id:String} AND type = 'QueryFinish'
    AND query_kind = 'Select'
ORDER BY root DESC, host
FORMAT TSVWithNames
SQL
```

## 7.7a  Follow the workers · 查看分片处理器

Stay in the original shell after 7.7. This block uses the existing request ID. It reads the workers’ logs and keeps only the child SELECTs, excluding requests for table structure. Match each worker ID to 7.7.

执行完 7.7 后留在原终端。下面的命令沿用入口 ID，到两个分片查处理器，筛出读取数据的 SELECT，排除查询表结构的请求。将每个分片的 ID 与 7.7 对照。

```sh
ch --param_id="$demo-remote" <<'SQL'
SELECT hostName() AS host, query_id, name, elapsed_us AS run_us, output_rows
FROM clusterAllReplicas('chapter7_workers', system.processors_profile_log)
WHERE initial_query_id = {id:String}
  AND query_id GLOBAL IN
  (
      SELECT query_id
      FROM clusterAllReplicas('chapter7_workers', system.query_log)
      WHERE initial_query_id = {id:String}
        AND type = 'QueryFinish' AND query_kind = 'Select'
  )
ORDER BY host, run_us DESC, name
LIMIT 3 BY host
FORMAT TSVWithNames
SQL
```

Expect up to three processors per worker. If a node is missing, repeat the log flush loop in 7.7 and retry 7.7a. Keep the same demo prefix.

每个分片最多显示三个处理器。若缺少某个分片，保留 demo，只重跑 7.7 中从 for 到 done 的刷新循环，再跑 7.7a。

## 7.8  Test table · 小表

```sh
ch --multiquery <<'SQL'
CREATE DATABASE IF NOT EXISTS chapter7_tools;
CREATE OR REPLACE TABLE chapter7_tools.events (id UInt32)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1024;
INSERT INTO chapter7_tools.events SELECT number FROM numbers(16384);
SQL
```

## 7.9  Plan · 索引

```sh
ch <<'SQL'
EXPLAIN PLAN indexes = 1
SELECT id % 4 AS k, count()
FROM chapter7_tools.events
WHERE id >= 4096 AND id < 5120
GROUP BY k ORDER BY k
SETTINGS max_threads = 2, use_query_condition_cache = 0,
         use_skip_indexes_on_data_read = 0
SQL
```

## 7.10  Pipeline · 管线

```sh
ch <<'SQL'
EXPLAIN PIPELINE
SELECT id % 4 AS k, count()
FROM chapter7_tools.events
WHERE id >= 4096 AND id < 5120
GROUP BY k ORDER BY k
SETTINGS max_threads = 2, use_query_condition_cache = 0,
         use_skip_indexes_on_data_read = 0
SQL
```

## 7.11  Analyze · 实测工作量

```sh
ch <<'SQL'
EXPLAIN ANALYZE
SELECT id % 4 AS k, count()
FROM chapter7_tools.events
WHERE id >= 4096 AND id < 5120
GROUP BY k ORDER BY k
SETTINGS max_threads = 2, use_query_condition_cache = 0,
         use_skip_indexes_on_data_read = 0
SQL
```

## 7.12  Where does the CPU spend its time? · CPU 在忙什么？

This query hashes 300 million numbers so the profiler has time to collect stacks. Use the CPU samples for 7.13. The daily report starts independently at 7.14.

这里对 3 亿个数字做哈希计算，给采样器留出时间。7.13 使用其中的 CPU 样本绘图。只做日报实验可以从 7.14 开始。

```sh
ch --query_id="$demo-sample" --max_threads=2 \
    --query_profiler_cpu_time_period_ns=5000000 \
    --query_profiler_real_time_period_ns=5000000 \
    --query 'SELECT sum(cityHash64(number)) FROM numbers_mt(300000000)'
ch --query 'SYSTEM FLUSH LOGS'
ch --param_id="$demo-sample" <<'SQL'
SELECT trace_type, count() AS samples
FROM system.trace_log
WHERE query_id = {id:String} AND trace_type IN ('CPU', 'Real')
GROUP BY trace_type ORDER BY trace_type
FORMAT TSVWithNames
SQL
```

## 7.13  Optional SVG · 可选绘图

```sh
ch --param_id="$demo-sample" > cpu-folded.txt <<'SQL'
SELECT arrayJoin(flameGraph(arrayReverse(trace)))
FROM system.trace_log
WHERE query_id = {id:String} AND trace_type = 'CPU'
SETTINGS allow_introspection_functions = 1
FORMAT TabSeparatedRaw
SQL
fg_repo=https://raw.githubusercontent.com/brendangregg/FlameGraph
curl -fsSL "$fg_repo/41fee1f99f/flamegraph.pl" -o flamegraph.pl &&
    perl flamegraph.pl --hash --width 820 --height 18 \
        --fontsize 14 --bgcolors '#ffffff' \
        --title 'ClickHouse CPU flame graph' \
        cpu-folded.txt > cpu-flamegraph.svg
```
