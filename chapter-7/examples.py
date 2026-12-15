#!/usr/bin/env python3
"""Run the chapter's small examples without loading the case-study data."""

import argparse
import json
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import example_client as run

SETUP = """CREATE DATABASE IF NOT EXISTS chapter7_tools;
CREATE OR REPLACE TABLE chapter7_tools.events (id UInt32)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1024;
INSERT INTO chapter7_tools.events SELECT number FROM numbers(16384);"""
EXPLAIN_QUERY = """SELECT id % 4 AS k, count()
FROM chapter7_tools.events
WHERE id >= 4096 AND id < 5120
GROUP BY k ORDER BY k
SETTINGS max_threads = 2, use_query_condition_cache = 0,
         use_skip_indexes_on_data_read = 0"""
LOG_LOAD = "SELECT sum(number) FROM numbers(10000)"
DISTINCT_LOAD = "SELECT uniqExact(number) FROM numbers_mt(3000000)"
SAMPLE_LOAD = "SELECT sum(cityHash64(number)) FROM numbers_mt(300000000)"
LIVE_LOAD = "SELECT sleep(2)"
PROCESSOR_LOAD = "SELECT sleep(0.15)"
REMOTE_LOAD = """SELECT hostName() AS worker
FROM cluster('chapter7_workers', system.one)
ORDER BY worker FORMAT TSVWithNames"""

LOOKUPS = {
    "processes": """SELECT round(elapsed, 2) AS elapsed_s, read_rows, memory_usage
FROM system.processes
WHERE query_id = {id:String}
FORMAT TSVWithNames""",
    "query-log": """SELECT query_duration_ms AS ms, read_rows, read_bytes,
       result_rows, memory_usage AS memory_B
FROM system.query_log
WHERE type = 'QueryFinish' AND query_id = {id:String}
FORMAT TSVWithNames""",
    "processors": """SELECT name, elapsed_us AS run_us, input_wait_elapsed_us AS wait_in_us,
       output_wait_elapsed_us AS wait_out_us
FROM system.processors_profile_log
WHERE query_id = {id:String}
ORDER BY elapsed_us DESC, name LIMIT 4
FORMAT TSVWithNames""",
    "metrics": """SELECT event_time_microseconds AS sampled_at,
       memory_usage AS memory_B, peak_memory_usage AS peak_B
FROM system.query_metric_log
WHERE query_id = {id:String}
ORDER BY event_time_microseconds LIMIT 4
FORMAT TSVWithNames""",
    "threads": """SELECT thread_name, thread_id, query_duration_ms AS ms,
       peak_memory_usage AS peak_B
FROM system.query_thread_log
WHERE query_id = {id:String}
ORDER BY query_duration_ms DESC, thread_id LIMIT 4
FORMAT TSVWithNames""",
    "cluster": """SELECT hostName() AS host, is_initial_query AS root, query_id,
       query_duration_ms AS ms, read_rows
FROM clusterAllReplicas('chapter7_logs', system.query_log)
WHERE initial_query_id = {id:String} AND type = 'QueryFinish'
    AND query_kind = 'Select'
ORDER BY root DESC, host
FORMAT TSVWithNames""",
    "worker-processors": """SELECT hostName() AS host, query_id, name, elapsed_us AS run_us, output_rows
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
FORMAT TSVWithNames""",
    "samples": """SELECT trace_type, count() AS samples
FROM system.trace_log
WHERE query_id = {id:String} AND trace_type IN ('CPU', 'Real')
GROUP BY trace_type ORDER BY trace_type
FORMAT TSVWithNames""",
    "stacks": """SELECT arrayJoin(flameGraph(arrayReverse(trace)))
FROM system.trace_log
WHERE query_id = {id:String} AND trace_type = 'CPU'
SETTINGS allow_introspection_functions = 1
FORMAT TabSeparatedRaw""",
}

DISTINCT_SETTINGS = ("--max_threads=2", "--log_query_threads=1", "--query_metric_log_interval=20")
SAMPLING_SETTINGS = ("--max_threads=2", "--query_profiler_cpu_time_period_ns=5000000",
                     "--query_profiler_real_time_period_ns=5000000")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="output directory for the actual example results")
    args = parser.parse_args()
    directory = args.directory.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    prefix = f"ch7-mini-{uuid4().hex[:8]}"

    def save(name, output):
        run.save(directory, name + ".txt", output)
        return output

    def lookup(name, role):
        output = save(name, run.query(LOOKUPS[name], {"id": f"{prefix}-{role}"}))
        if not output.strip():
            raise RuntimeError(f"{name} returned empty output")
        return output

    version = save("version", run.query("SELECT version()"))
    if version.strip() != "26.8.6.5":
        raise RuntimeError(f"Unexpected example server version: {version.strip()}")
    save("setup", run.query(SETUP, settings=("--multiquery",)))
    save("report", run.query(EXPLAIN_QUERY))

    command = run.client("coordinator", LIVE_LOAD, None, f"{prefix}-live")
    with subprocess.Popen(["docker", "compose", *command], cwd=run.ROOT,
                          stdout=subprocess.PIPE, text=True) as process:
        for _ in range(20):
            snapshot = run.query(LOOKUPS["processes"], {"id": f"{prefix}-live"})
            if run.tsv(snapshot) and float(run.tsv(snapshot)[0]["elapsed_s"]) >= 0.2:
                break
            time.sleep(0.05)
        output, _ = process.communicate(timeout=30)
    if process.returncode or not run.tsv(snapshot):
        raise RuntimeError("Live example did not capture a running query")
    save("live-result", output)
    save("processes", snapshot)

    save("log-result", run.query(LOG_LOAD, query_id=f"{prefix}-log"))
    save("processor-result", run.query(PROCESSOR_LOAD, query_id=f"{prefix}-proc",
                                       settings=("--log_processors_profiles=1",)))
    distinct = run.query(DISTINCT_LOAD, query_id=f"{prefix}-distinct", settings=DISTINCT_SETTINGS)
    save("distinct-result", distinct)
    if distinct.strip() != "3000000":
        raise RuntimeError("7.20 should count exactly 3,000,000 distinct values")
    save("remote-result", run.query(REMOTE_LOAD, query_id=f"{prefix}-remote"))
    save("sample-result", run.query(SAMPLE_LOAD, query_id=f"{prefix}-sample", settings=SAMPLING_SETTINGS))
    run.flush(*run.SERVICES)

    log = run.tsv(lookup("query-log", "log"))
    if len(log) != 1 or log[0]["read_rows"] != "10000" or log[0]["result_rows"] != "1":
        raise RuntimeError("Query log did not match the short aggregate")
    for name, role, minimum in (("processors", "proc", 2), ("metrics", "distinct", 2),
                                 ("threads", "distinct", 2), ("cluster", "remote", 3)):
        if len(run.tsv(lookup(name, role))) < minimum:
            raise RuntimeError(f"{name} did not contain enough example rows")
    samples = run.tsv((directory / "metrics.txt").read_text())
    print("7.20 memory samples (bytes):", ", ".join(row["memory_B"] for row in samples))
    cluster = run.tsv((directory / "cluster.txt").read_text())
    if len(cluster) != 3 or {row["host"] for row in cluster} != set(run.SERVICES) or sum(
        int(row["root"]) for row in cluster
    ) != 1:
        raise RuntimeError("Cluster example did not correlate the coordinator and workers")

    workers = {(row["host"], row["query_id"]) for row in cluster if row["root"] == "0"}
    processors = run.tsv(lookup("worker-processors", "remote"))
    if {(row["host"], row["query_id"]) for row in processors} != workers:
        raise RuntimeError("7.23 did not match both SELECT IDs from 7.22. Check worker logs.")

    for name, command in (("plan", "EXPLAIN PLAN indexes = 1"),
                          ("pipeline", "EXPLAIN PIPELINE"), ("analyze", "EXPLAIN ANALYZE")):
        output = save(name, run.query(f"{command}\n{EXPLAIN_QUERY}"))
        if not output.strip():
            raise RuntimeError(f"{command} did not produce output")
    types = {row["trace_type"] for row in run.tsv(lookup("samples", "sample"))}
    if types != {"CPU", "Real"}:
        raise RuntimeError("See samples.txt. Check sampling support or increase SAMPLE_LOAD "
                           "and rerun. The daily lab can start independently at 7.1.")
    lookup("stacks", "sample")

    run.save(directory, "manifest.json", json.dumps({
        "prefix": prefix, "server_version": version.strip(),
        "processor_logging": "--log_processors_profiles=1",
        "distinct_settings": DISTINCT_SETTINGS, "sampling_settings": SAMPLING_SETTINGS,
    }, indent=2) + "\n")
    print(f"All example checks passed. Results: {directory}")
    print("Use stacks.txt as input for the optional SVG in Listing 7.25.")


if __name__ == "__main__":
    main()
