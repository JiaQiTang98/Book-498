#!/usr/bin/env python3
"""Run the Chapter 7 query profiling lab and save reproducible evidence."""

import argparse
import csv
from hashlib import sha256
import io
import json
from pathlib import Path
from statistics import median
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parent
SERVICES = ("coordinator", "shard1", "shard2")
DAY = {"start": "2013-07-15", "end": "2013-07-16"}
MONTH = {"start": "2013-07-01", "end": "2013-08-01"}
SETTINGS = ("--max_threads=2", "--use_query_cache=0", "--use_query_condition_cache=0")


def compose(*args, **options):
    return subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, check=True, text=True, **options
    )


def client(node, sql, params=None, query_id=None, settings=()):
    args = ["exec", "-T", node, "clickhouse-client", *settings]
    if query_id is not None:
        args.append(f"--query_id={query_id}")
    args.extend(f"--param_{name}={value}" for name, value in (params or {}).items())
    return [*args, "--query", sql]


def query(sql, params=None, *, node="coordinator", query_id=None, settings=(), stdin=None):
    return compose(
        *client(node, sql, params, query_id, settings),
        stdin=stdin, stdout=subprocess.PIPE, timeout=120,
    ).stdout


def sql(name):
    return (ROOT / "sql" / f"{name}.sql").read_text().strip()


def tsv(text):
    return list(csv.DictReader(io.StringIO(text), delimiter="\t"))


def verify(condition, message, checks):
    if not condition:
        raise RuntimeError(message)
    checks.append(message)


def save(directory, filename, value):
    (directory / filename).write_text(value)


def flush(*nodes):
    for node in nodes:
        query("SYSTEM FLUSH LOGS", node=node)


def seed(rows, clickbench_tsv):
    for node in SERVICES:
        query("CREATE DATABASE IF NOT EXISTS chapter7", node=node)
    query("""
        CREATE OR REPLACE TABLE chapter7.fixture
        (EventDate Date32, CounterID Int32, UserID Int64, bucket UInt8)
        ENGINE = MergeTree ORDER BY tuple()
    """)
    if clickbench_tsv:
        query("""
            CREATE OR REPLACE TABLE chapter7.imported
            (EventDate Date32, CounterID Int32, UserID Int64)
            ENGINE = MergeTree ORDER BY tuple()
        """)
        with clickbench_tsv.open("rb") as input_file:
            query("INSERT INTO chapter7.imported FORMAT TSV", stdin=input_file)
        query("""
            INSERT INTO chapter7.fixture
            SELECT EventDate, CounterID, UserID,
                   toUInt8((row_number() OVER
                       (PARTITION BY EventDate ORDER BY cityHash64(CounterID, UserID),
                        CounterID, UserID) - 1) % 10)
            FROM chapter7.imported
        """)
    else:
        query(sql("fixture"), {"rows": rows})

    for relation, sort_key in (("hits_by_user", "UserID"), ("hits_by_date", "EventDate")):
        query(sql("create_local"), {"relation": relation, "sort_key": sort_key})
        query("""
            INSERT INTO chapter7.{relation:Identifier}
            SELECT EventDate, CounterID, UserID FROM chapter7.fixture
        """, {"relation": relation})

    distribution = {}
    for layout, boundary in (("balanced", 5), ("skewed", 9)):
        local = f"hits_{layout}_local"
        distribution[layout] = {}
        for node, lo, hi in (("shard1", 0, boundary), ("shard2", boundary, 10)):
            params = {"relation": local, "sort_key": "EventDate", "lo": lo, "hi": hi}
            query(sql("create_local"), params, node=node)
            query("""
                INSERT INTO chapter7.{relation:Identifier}
                SELECT EventDate, CounterID, UserID
                FROM remote('coordinator', chapter7.fixture)
                WHERE bucket >= {lo:UInt8} AND bucket < {hi:UInt8}
            """, params, node=node)
            distribution[layout][node] = int(query(
                "SELECT count() FROM chapter7.{relation:Identifier}", params, node=node
            ))
        query("""
            CREATE OR REPLACE TABLE chapter7.{relation:Identifier}
            AS chapter7.hits_by_date
            ENGINE = Distributed('chapter7_workers', 'chapter7', {local:String})
        """, {"relation": f"hits_{layout}", "local": local})
    return distribution


CASES = (
    ("scan", "report", "hits_by_user", "report", "hits_by_date", DAY),
    ("top", "top_sites", "hits_by_date", "top_sites_two_pass", "hits_by_date", MONTH),
    ("distributed", "report", "hits_skewed", "report", "hits_balanced", MONTH),
)


def run_comparisons(directory, prefix, repeats, checks):
    reference = {}
    for label, a_sql, a_table, b_sql, b_table, dates in CASES:
        variants = (("a", a_sql, a_table), ("b", b_sql, b_table))
        for suffix, source, table in variants:
            query(sql(source), {**dates, "relation": table}, settings=SETTINGS)
            if label == "scan":
                plan = query(
                    f"EXPLAIN indexes = 1 {sql(source)}", {**dates, "relation": table},
                    settings=(*SETTINGS, "--use_skip_indexes_on_data_read=0"),
                )
                save(directory, f"scan-{suffix}-explain.txt", plan)
        for n in range(repeats):
            ordered = variants if n % 2 == 0 else variants[::-1]
            for suffix, source, table in ordered:
                result = query(
                    sql(source) + "\nFORMAT TSVWithNames",
                    {**dates, "relation": table},
                    query_id=f"{prefix}{label}-{suffix}-{n + 1}",
                    settings=SETTINGS,
                )
                if label not in reference:
                    reference[label] = result
                    verify(len(tsv(result)) > 0, f"{label}: report contains rows", checks)
                verify(result == reference[label],
                       f"{label}-{suffix}-{n + 1}: report matches the baseline", checks)
                if n == 0:
                    save(directory, f"{label}-{suffix}.tsv", result)

    local = query(
        sql("report") + "\nFORMAT TSVWithNames",
        {**MONTH, "relation": "hits_by_date"}, settings=SETTINGS,
    )
    verify(local == reference["distributed"],
           "distributed report matches the single-node report", checks)


def run_local_profiles(directory, prefix, checks):
    params = {**MONTH, "relation": "hits_by_date"}
    report = sql("top_sites")
    for filename, explain in (
        ("explain-pipeline.txt", "EXPLAIN PIPELINE"),
        ("explain-analyze.txt", "EXPLAIN ANALYZE"),
    ):
        output = query(f"{explain} {report}", params, settings=SETTINGS)
        verify(bool(output.strip()), f"{explain}: captured output", checks)
        save(directory, filename, output)

    for variant, source in (("a", "top_sites"), ("b", "top_sites_two_pass")):
        profile_id = prefix + f"local-profile-{variant}"
        query(sql(source), params, query_id=profile_id,
              settings=(*SETTINGS, "--log_processors_profiles=1"))
    flush("coordinator")
    output = query("""
        SELECT query_id, name, elapsed_us, input_wait_elapsed_us, output_wait_elapsed_us,
               input_rows, output_rows
        FROM system.processors_profile_log
        WHERE event_date >= yesterday() AND startsWith(query_id, {prefix:String})
        ORDER BY query_id, elapsed_us DESC, name
        FORMAT TSVWithNames
    """, {"prefix": prefix + "local-profile-"})
    observed = {row["query_id"][-1] for row in tsv(output) if "Aggregat" in row["name"]}
    verify(observed == {"a", "b"}, "processor log contains both aggregation variants", checks)
    save(directory, "processors.tsv", output)

    # Use a separate CPU workload so sampling does not affect the case measurements.
    sample_id = prefix + "sample"
    query("SELECT sum(cityHash64(number, 42)) FROM numbers_mt(100000000)",
          query_id=sample_id, settings=(
              *SETTINGS, "--log_query_threads=1", "--query_metric_log_interval=20",
              "--query_profiler_cpu_time_period_ns=5000000",
              "--query_profiler_real_time_period_ns=5000000",
          ))
    flush("coordinator")
    for source, columns, ordering, filename in (
        ("query_thread_log", "thread_id, thread_name, query_duration_ms, peak_memory_usage",
         "thread_id", "query-threads.tsv"),
        ("query_metric_log", "event_time_microseconds, memory_usage, peak_memory_usage",
         "event_time_microseconds", "query-metrics.tsv"),
        ("trace_log", "trace_type, count() AS samples",
         "trace_type", "trace-samples.tsv"),
    ):
        group = "GROUP BY trace_type" if source == "trace_log" else ""
        output = query(f"""
            SELECT {columns} FROM system.{source}
            WHERE event_date >= yesterday() AND query_id = {{id:String}}
            {group} ORDER BY {ordering} FORMAT TSVWithNames
        """, {"id": sample_id})
        verify(bool(tsv(output)), f"{source}: captured rows for the sample query", checks)
        save(directory, filename, output)

    kinds = {row["trace_type"] for row in tsv((directory / "trace-samples.tsv").read_text())}
    verify({"CPU", "Real"} <= kinds, "sampling collected both CPU and wall-clock stacks", checks)
    stacks = query("""
        SELECT arrayJoin(flameGraph(arrayReverse(trace)))
        FROM system.trace_log
        WHERE event_date >= yesterday() AND query_id = {id:String} AND trace_type = 'CPU'
        FORMAT TabSeparatedRaw
    """, {"id": sample_id}, settings=("--allow_introspection_functions=1",))
    verify(bool(stacks.strip()), "CPU flame graph has folded stacks", checks)
    save(directory, "cpu-folded.txt", stacks)


def run_distributed_profiles(directory, prefix, checks):
    for variant, table in (("a", "hits_skewed"), ("b", "hits_balanced")):
        result = query(
            sql("report") + "\nFORMAT TSVWithNames", {**MONTH, "relation": table},
            query_id=f"{prefix}distributed-profile-{variant}",
            settings=(*SETTINGS, "--log_processors_profiles=1"),
        )
        verify(result == (directory / f"distributed-{variant}.tsv").read_text(),
               f"distributed profile {variant}: report matches the timed query", checks)

    live_id = prefix + "live"
    # The CPU expression makes this separate probe long enough to poll on a laptop.
    workload = """
        SELECT sum(cityHash64(UserID, replica))
        FROM chapter7.hits_balanced
        ARRAY JOIN range(1024) AS replica
        WHERE EventDate = '2013-07-15'
    """
    command = client("coordinator", workload, query_id=live_id, settings=SETTINGS)
    snapshots = []
    with subprocess.Popen(["docker", "compose", *command], cwd=ROOT,
                          stdout=subprocess.PIPE, text=True) as process:
        try:
            for _ in range(12):
                snapshot = query("""
                    SELECT hostName() AS host, is_initial_query, query_id, initial_query_id,
                           elapsed, read_rows, read_bytes, memory_usage
                    FROM clusterAllReplicas('chapter7_logs', system.processes)
                    WHERE initial_query_id = {id:String}
                    ORDER BY is_initial_query DESC, host
                    FORMAT TSVWithNames
                """, {"id": live_id})
                snapshots.append(snapshot)
                hosts = {row["host"] for row in tsv(snapshot)}
                if hosts == set(SERVICES) or process.poll() is not None:
                    break
                time.sleep(0.15)
            process.communicate(timeout=120)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()
    verify(process.returncode == 0, "distributed live probe completed", checks)
    snapshot = max(snapshots, key=lambda rows: len(tsv(rows)))
    verify({row["host"] for row in tsv(snapshot)} == set(SERVICES),
           "live process snapshot contains the coordinator and both shards", checks)
    save(directory, "live-processes.tsv", snapshot)

    flush(*SERVICES)
    processors = query(sql("distributed_processors"), {"prefix": prefix + "distributed-profile-"})
    observed = {(row["initial_query_id"][-1], row["host"]) for row in tsv(processors)}
    verify(observed == {(variant, host) for variant in ("a", "b") for host in SERVICES},
           "distributed processor logs cover both layouts and all three nodes", checks)
    save(directory, "distributed-processors.tsv", processors)


def run_threshold_controls(directory, prefix, pairs, checks):
    settings_by_mode = {
        "auto": (),
        "early": ("--group_by_two_level_threshold=1", "--group_by_two_level_threshold_bytes=0"),
        "single": ("--group_by_two_level_threshold=0", "--group_by_two_level_threshold_bytes=0"),
    }
    tables = {"skewed": "hits_skewed", "balanced": "hits_balanced"}
    names = tuple(settings_by_mode)
    reference = (directory / "distributed-a.tsv").read_text()
    report = sql("report") + "\nFORMAT TSVWithNames"
    prefix += "threshold-"
    requests = {}

    def measure(mode, layout, query_id=None, *, profile=False):
        settings = (*SETTINGS, *settings_by_mode[mode])
        if profile:
            settings += ("--log_processors_profiles=1",)
        result = query(report, {**MONTH, "relation": tables[layout]}, query_id=query_id, settings=settings)
        if result != reference:
            raise RuntimeError(f"Threshold control {mode}/{layout} changed the ordered report")

    for mode in names:
        for layout in tables:
            measure(mode, layout)

    for kind, count in (("timed", pairs), ("profile", min(pairs, 5))):
        for trial in range(count):
            offset = trial % len(names)
            for mode in names[offset:] + names[:offset]:
                for layout in (tuple(tables) if trial % 2 == 0 else tuple(reversed(tables))):
                    request = f"{prefix}{kind}-{mode}-{layout}-{trial + 1:02d}"
                    measure(mode, layout, request, profile=kind == "profile")
                    requests[request] = (kind, mode, layout)

    flush(*SERVICES)
    query_log = query(sql("query_log"), {"prefix": prefix})
    processor_log = query(sql("distributed_processors"), {"prefix": prefix + "profile-"})
    save(directory, "threshold-query-log.tsv", query_log)
    save(directory, "threshold-processors.tsv", processor_log)
    records = tsv(query_log)
    operators = tsv(processor_log)
    summary = {}
    for request, (kind, mode, layout) in requests.items():
        cohort = [row for row in records if row["initial_query_id"] == request]
        roots = [row for row in cohort if row["is_initial_query"] == "1"]
        workers = [row for row in cohort if row["is_initial_query"] == "0"]
        verify(len(roots) == 1 and roots[0]["host"] == "coordinator"
               and len(workers) == 2 and {row["host"] for row in workers} == {"shard1", "shard2"},
               f"{request}: coordinator and both workers logged", checks)
        root = roots[0]
        verify(sum(int(row["read_rows"]) for row in workers) == int(root["read_rows"]),
               f"{request}: worker reads add up to the coordinator total", checks)
        if kind == "profile":
            logged = {row["host"] for row in operators if row["initial_query_id"] == request}
            verify(logged == set(SERVICES), f"{request}: all three processor logs found", checks)

        conversions = {row["host"]: int(row["converted_to_two_level"]) for row in workers}
        initialized = {row["host"]: int(row["initialized_as_two_level"]) for row in workers}
        if mode in ("early", "single"):
            applied = all(value > 0 or initialized[host] > 0 for host, value in conversions.items())
            disabled = all(value == 0 and initialized[host] == 0 for host, value in conversions.items())
            verify(applied if mode == "early" else disabled,
                   f"{request}: both shards took the requested aggregation path", checks)
        summary[request] = {
            "kind": kind, "mode": mode, "layout": layout,
            "coordinator_ms": int(root["query_duration_ms"]),
            "coordinator_network_bytes": int(root["network_receive_bytes"]),
            "shard_ms": {row["host"]: int(row["query_duration_ms"]) for row in workers},
            "shard_conversions": conversions, "shard_initialized_two_level": initialized,
        }
    save(directory, "threshold-summary.json", json.dumps({
        "timed_pairs_per_mode": pairs, "profile_pairs_per_mode": min(pairs, 5),
        "ordered_report_sha256": sha256(reference.encode()).hexdigest(),
        "requests": summary,
    }, indent=2) + "\n")
    checks.append("all threshold-control reports match the ordered single-node baseline")


def summarize(directory, prefix, repeats, distribution, checks):
    flush(*SERVICES)
    output = query(sql("query_log"), {"prefix": prefix})
    save(directory, "query-log.tsv", output)
    rows = tsv(output)
    summary = {}
    for label, *_ in CASES:
        summary[label] = {}
        for variant in ("a", "b"):
            run_ids = [f"{prefix}{label}-{variant}-{n + 1}" for n in range(repeats)]
            root = [row for row in rows
                    if row["query_id"] in run_ids and row["is_initial_query"] == "1"]
            verify(len(root) == repeats, f"{label}-{variant}: all initial query logs found", checks)
            metrics = (
                "query_duration_ms", "read_rows", "read_bytes", "memory_usage", "cpu_us",
                "network_receive_bytes", "network_send_bytes",
            )
            summary[label][variant] = {
                f"median_{name}": median(int(row[name]) for row in root) for name in metrics
            }
            if label == "distributed":
                per_shard = {}
                for root_row in root:
                    children = [row for row in rows if
                                row["initial_query_id"] == root_row["query_id"]
                                and row["is_initial_query"] == "0"]
                    verify(len(children) == 2 and {row["host"] for row in children} == {"shard1", "shard2"},
                           f"{root_row['query_id']}: both shard query logs found", checks)
                    verify(sum(int(row["read_rows"]) for row in children) == int(root_row["read_rows"]),
                           f"{root_row['query_id']}: initial read_rows matches both shards", checks)
                    for child in children:
                        per_shard.setdefault(child["host"], []).append(child)
                summary[label][variant]["shards"] = {
                    host: {f"median_{name}": median(int(row[name]) for row in shard_rows)
                           for name in metrics} for host, shard_rows in per_shard.items()
                }
    verify(summary["scan"]["b"]["median_read_rows"] < summary["scan"]["a"]["median_read_rows"],
           "the date-sorted layout reads fewer rows for the day report", checks)
    balanced, skewed = distribution["balanced"], distribution["skewed"]
    verify(sum(balanced.values()) == sum(skewed.values()) and abs(balanced["shard1"] / sum(balanced.values()) - 0.5) < 0.01,
           "balanced and skewed layouts contain the same number of rows, with 50/50 placement in the balanced layout", checks)
    verify(abs(skewed["shard1"] / sum(skewed.values()) - 0.9) < 0.01,
           "skewed layout places 90% of rows on shard1", checks)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=3_200_000,
                        help="synthetic fixture rows (default: 3200000)")
    parser.add_argument("--repeats", type=int, default=5, help="timed runs per variant (default: 5)")
    parser.add_argument("--threshold-pairs", type=int, default=0,
                        help="run this many distributed pairs per aggregation mode on the synthetic fixture")
    parser.add_argument("--clickbench-tsv", type=Path, help="optional Chapter 6 TSV without a header")
    options = parser.parse_args()
    if options.rows < 160_000 or options.repeats < 1:
        parser.error("--rows must be at least 160000 and --repeats must be positive")
    if options.clickbench_tsv and not options.clickbench_tsv.is_file():
        parser.error("--clickbench-tsv must point to an existing file")

    if options.threshold_pairs < 0:
        parser.error("--threshold-pairs must be nonnegative")
    if options.threshold_pairs and options.clickbench_tsv:
        parser.error("--threshold-pairs requires the generated fixture")

    prefix = f"ch7-{uuid.uuid4().hex[:12]}-"
    directory = ROOT / "results" / prefix.rstrip("-")
    directory.mkdir(parents=True)
    print(f"Evidence: {directory}", flush=True)
    checks = []
    try:
        compose("up", "-d", "--wait", "--wait-timeout", "75", timeout=120)
        distribution = seed(options.rows, options.clickbench_tsv)
        run_comparisons(directory, prefix, options.repeats, checks)
        run_local_profiles(directory, prefix, checks)
        run_distributed_profiles(directory, prefix, checks)
        summary = summarize(directory, prefix, options.repeats, distribution, checks)
        if options.threshold_pairs:
            run_threshold_controls(directory, prefix, options.threshold_pairs, checks)
        metadata = {
            "version": query("SELECT version()").strip(),
            "fixture": "chapter6-clickbench" if options.clickbench_tsv else "synthetic-clickstream",
            "repeats": options.repeats,
            "distribution": distribution,
            "results": summary,
        }
        save(directory, "summary.json", json.dumps(metadata, indent=2) + "\n")
        print("All checks passed.")
    finally:
        if checks:
            save(directory, "checks.txt", "\n".join(checks) + "\n")


if __name__ == "__main__":
    main()
