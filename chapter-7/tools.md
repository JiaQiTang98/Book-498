# Optional cases / 扩展示例

In chapter-7, start with 7.18. Then use 7.19, 7.20–21, 7.22–23 or 7.24–25. Keep the same shell.

回到 chapter-7 目录，先运行 7.18，再从 7.19、7.20～21、7.22～23 和 7.24～25 任选一组。在同一个终端里执行。

## 7.18  Start the optional examples / 启动扩展示例

```sh
docker compose up -d --wait
ch() { docker compose exec -T coordinator clickhouse-client "$@"; }
demo="ch7-mini-$(date +%s)"
printf '%s\n' "$demo"
ch --query 'SELECT version()'
```

## 7.19  Catch a live query / 观察运行中的查询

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

## 7.20  Sample an exact count / 采集去重查询的内存变化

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

## 7.21  Look up its threads / 查看线程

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

## 7.22  Follow two workers / 追踪两个分片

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

## 7.23  Identify worker processors / 核对分片处理器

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

## 7.24  Collect CPU samples / 采集 CPU 样本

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

## 7.25  Draw a flame graph / 生成火焰图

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
