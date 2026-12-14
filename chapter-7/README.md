# Chapter 7 · How to Profile Your Query

Follow the ClickBench site report from Chapter 6 through three changes: a different table sort key, a two-pass aggregation, and a different placement of the same rows across two shards. Each experiment starts with a query ID, collects evidence about the work performed, and checks that the resulting report is identical.

## Run the lab

Use Python 3 and Docker Compose. The Compose file pins ClickHouse 26.8.6.5, the same image as the Chapter 6 main lab. It starts a coordinator and two workers on a private network with zero published ports. The default run uses 3.2 million deterministic synthetic clickstream rows and needs no dataset download.

```bash
cd chapter-7
python3 run.py
```

Run from the same directory to inspect the servers. Use a distinct `COMPOSE_PROJECT_NAME` for another concurrent run. Each invocation rebuilds the fixture tables in its Compose project. When finished, remove this lab's containers and volumes with `docker compose down --volumes`.

### Run the small tool examples

The examples use `numbers()`, a small separate MergeTree table, and a SELECT that reads one row on each worker. They do not require the report fixtures. From `chapter-7`, run:

```bash
docker compose up -d --wait
python3 examples.py results/tools
```

The output directory contains the raw example outputs for the live query, completed-query log, processor waits, query metrics, thread log, cross-node lookup, all three EXPLAIN modes, and sampling. `stacks.txt` is folded CPU stack input for a compatible FlameGraph renderer.

### Run the distributed aggregation control

```bash
python3 run.py --threshold-pairs 12
```

On the generated fixture this adds 12 timed pairs per aggregation mode and 5 separate processor-profile pairs per mode. The modes use default thresholds, early two-level conversion, and single-level aggregation. The runner validates the ordered report and collects the coordinator and both workers' records through `clusterAllReplicas`. It checks that the forced modes took the requested path. Timing varies by machine and run.

### Replay the actual Chapter 6 sample

After the Chapter 6 lab has created its Iceberg table, export its three report columns as headerless TSV. Run these commands from `chapter-7`:

```bash
(
  cd ../chapter-6
  docker compose exec -T clickhouse clickhouse-client --query '
    SELECT EventDate, CounterID, UserID
    FROM lake.`analytics.hits`
    FORMAT TSV'
) > /tmp/chapter6-clickbench.tsv

python3 run.py --clickbench-tsv /tmp/chapter6-clickbench.tsv
```

The July 15 report and the July monthly report use the same date windows as Chapter 6. The controlled fixture has more rows and sites to make scan, aggregation and shard differences easier to see. The Chapter 6 sample has seven sites in the monthly report. It provides a useful control for the Top 20 rewrite because every site's exact distinct count still has to be computed.

## Experiment sequence

| Case | A | B | Evidence |
|---|---|---|---|
| Scan pruning | Local table sorted by `UserID` | Same rows sorted by `EventDate` | Compare selected granules, rows and bytes for the July 15 report. Both tables use the same granularity and have no partition key. |
| Aggregation work | Compute exact unique users for all sites and return the 20 sites with the most hits | Find the same 20 sites by hits first, then compute exact unique users for those sites | Compare CPU, memory, total time and rows read. The second scan can trade storage work for less aggregation. The site ID breaks ranking ties in both forms. |
| Distributed profiling | About 90% of every day's rows on shard 1 | About 50% of every day's rows on shard 1 | Correlate the coordinator and each worker by `initial_query_id`. Compare per-shard reads and duration as well as coordinator latency. The lab also checks the whole distributed report against the local report. |

Each variant gets a warmup and five timed runs by default. The script alternates A/B order, disables the query and query-condition caches, and compares the complete ordered outputs. Use `--repeats` to change the number of pairs. The processor and sampling probes run separately from timed comparisons. Compare the observed numbers on your machine before making performance claims.

## Read the profiling evidence

The runner prints its `results/ch7-…/` directory. Each directory contains the query IDs for that run and can be shared independently.

| Evidence | How to use it |
|---|---|
| `scan-*-explain.txt` | Compare `PrimaryKey` and `Granules` before and after changing the sort key. |
| `explain-pipeline.txt`, `explain-analyze.txt`, `processors.tsv` | Compare pipeline structure, measurements on the executed plan, and per-processor execution and wait times. Use the single-node query for `EXPLAIN ANALYZE`. |
| `query-log.tsv` | Filter by `initial_query_id` to get the request and its worker queries. Use the initial record for server-side latency and total scanned rows. Use child records to compare per-shard scans, CPU and network counters. |
| `live-processes.tsv`, `distributed-processors.tsv` | Follow one live request across the nodes and compare processor work and waits for separate profiling requests on the two layouts. |
| `threshold-query-log.tsv`, `threshold-processors.tsv`, `threshold-summary.json` | Read every coordinator and shard record, aggregate-path counter, and processor total for the three aggregation modes. The summary labels each timed and instrumented request and records the matching report hash. |
| `query-threads.tsv`, `query-metrics.tsv`, `trace-samples.tsv`, `cpu-folded.txt` | Follow a separate CPU query through thread statistics, the memory timeline, CPU and wall-clock stack counts, and folded CPU stacks. Folded stacks can be rendered with FlameGraph. |
| `summary.json`, `checks.txt`, `scan-*.tsv`, `top-*.tsv`, `distributed-*.tsv` | Read the run's medians, placement, correctness checks and representative report results. |

## Chapter sequence

1. Find a query in the system tables, then use `clusterAllReplicas` to follow a distributed request across nodes.
2. Compare the execution plan, physical pipeline, and runtime plan for the same small query.
3. Collect CPU and wall-clock stack samples.
4. Combine those observations in the scan, aggregation, and distributed report experiments.

- [ClickHouse query log](https://clickhouse.com/docs/reference/system-tables/query_log)
- [EXPLAIN](https://clickhouse.com/docs/reference/statements/explain)
- [Sampling query profiler](https://clickhouse.com/docs/concepts/features/performance/troubleshoot/sampling-query-profiler)
- [cluster and clusterAllReplicas](https://clickhouse.com/docs/reference/functions/table-functions/cluster)
