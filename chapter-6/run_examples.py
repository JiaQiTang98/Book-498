#!/usr/bin/env python3
import csv
import hashlib
import io
import json
import secrets
import statistics
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CLIENT = ("docker", "compose", "exec", "-T", "clickhouse", "clickhouse-client")
COMMON = {
    "max_threads": 2,
    "log_queries": 1,
    "log_query_settings": 1,
    "use_query_cache": 0,
    "use_query_condition_cache": 0,
    "enable_filesystem_cache": 0,
    "use_iceberg_metadata_files_cache": 0,
    "use_iceberg_partition_pruning": 1,
}
DAY = {"start": "2013-07-15", "end": "2013-07-16"}
MONTH = {"start": "2013-07-01", "end": "2013-08-01"}
LAKE = {"db": "lake", "relation": "analytics.hits"}
METRICS = ("query_duration_ms", "read_rows", "read_bytes", "object_storage_opened_objects", "s3_read_bytes")


def query(sql, *, parameters=None, settings=None, query_id=None):
    args = list(CLIENT)
    if query_id:
        args.append(f"--query_id={query_id}")
    args.extend(f"--param_{key}={value}" for key, value in (parameters or {}).items())
    args.extend(f"--{key}={value}" for key, value in (settings or {}).items())
    return subprocess.run(args, input=sql, text=True, check=True, cwd=ROOT, stdout=subprocess.PIPE).stdout


def sql_file(name, **kwargs):
    return query((ROOT / "sql" / name).read_text(), **kwargs)


def rows(text):
    return list(csv.DictReader(io.StringIO(text), delimiter="\t"))


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def main(fixture_path):
    fixture = json.loads(Path(fixture_path).read_text())
    s0, s1 = fixture["snapshot_ids"]
    check(s1 == fixture["snapshot_id"], "Expected the complete fixture in the second snapshot")
    tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)
    prefix = "ch6-examples-" + tag + "-"
    out = ROOT / "results" / ("examples-" + tag)
    out.mkdir(parents=True)
    relation = "hits_" + tag.lower().replace("-", "_")
    merge_tree = {"db": "chapter6_examples", "relation": relation}
    snapshot = {**COMMON, "iceberg_snapshot_id": s1}

    def report(table, window, *, settings=snapshot, query_id=None):
        return sql_file("06_report.sql", parameters={**table, **window}, settings=settings, query_id=query_id)

    historical = report(LAKE, DAY, settings={**COMMON, "iceberg_snapshot_id": s0})
    newest = report(LAKE, DAY)
    replay = report(LAKE, DAY, settings={**COMMON, "iceberg_snapshot_id": s0})
    (out / "snapshot-s0.tsv").write_text(historical)
    (out / "snapshot-s1.tsv").write_text(newest)
    (out / "snapshot-s0-replay.tsv").write_text(replay)
    totals = [sum(int(row["hits"]) for row in rows(data)) for data in (historical, newest)]
    check(historical == replay and totals == [25_000, 50_000], f"Unexpected time-travel results: {totals}")

    narrow_id, wide_id = prefix + "projection-base", prefix + "projection-url"
    narrow = report(LAKE, DAY, query_id=narrow_id)
    wide = sql_file("07_url_projection.sql", parameters=DAY, settings=snapshot, query_id=wide_id)
    (out / "projection-base.tsv").write_text(narrow)
    (out / "projection-url.tsv").write_text(wide)
    check(rows(narrow) == [{k: v for k, v in row.items() if k != "url_bytes"} for row in rows(wide)],
          "The shared projection results differ")

    query("CREATE DATABASE IF NOT EXISTS chapter6_examples")
    sql_file("08_create_mergetree.sql", parameters={"relation": relation})
    insert_id = prefix + "insert"
    sql_file("09_load_mergetree.sql", parameters={"relation": relation}, settings=snapshot, query_id=insert_id)
    parts = query(
        "SELECT sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk "
        "FROM system.parts WHERE active AND database = 'chapter6_examples' "
        "AND table = {relation:String} FORMAT TSVWithNames",
        parameters={"relation": relation},
    )
    (out / "mergetree-parts.tsv").write_text(parts)
    check(int(rows(parts)[0]["rows"]) == fixture["total_rows"], "MergeTree row count differs")

    results = {}
    benchmark_ids = {}
    for name, window in (("day", DAY), ("month", MONTH)):
        results[name] = baseline = report(LAKE, window)
        check(report(merge_tree, window) == baseline, f"Engine results differ for {name}")
        (out / f"report-{name}.tsv").write_text(baseline)
        for pair in range(1, 6):
            engines = [("iceberg", LAKE), ("mergetree", merge_tree)]
            if pair % 2 == 0:
                engines.reverse()
            for engine, table in engines:
                query_id = f"{prefix}{name}-{pair}-{engine}"
                benchmark_ids.setdefault((name, engine), []).append(query_id)
                check(report(table, window, query_id=query_id) == baseline, f"Result drift in {query_id}")

    hybrid = sql_file("10_hybrid_report.sql",
                      parameters={**MONTH, "cutoff": "2013-07-21", "relation": relation}, settings=snapshot)
    (out / "hybrid.tsv").write_text(hybrid)
    check(hybrid == results["month"], "The hybrid report differs from the all-Iceberg report")

    query("SYSTEM FLUSH LOGS")
    raw_log = sql_file("04_query_log.sql", parameters={"query_prefix": prefix})
    (out / "query-log.tsv").write_text(raw_log)
    logged = {row["query_id"]: row for row in rows(raw_log)}

    def metrics(query_id):
        return {name: int(logged[query_id][name]) for name in METRICS}

    median_metrics = {
        name: {
            engine: {
                metric: statistics.median(metrics(qid)[metric] for qid in benchmark_ids[name, engine])
                for metric in METRICS
            } for engine in ("iceberg", "mergetree")
        } for name in ("day", "month")
    }
    check(metrics(wide_id)["read_bytes"] > metrics(narrow_id)["read_bytes"], "Expected URL to increase query read bytes")
    summary = {
        "snapshot_ids": [s0, s1],
        "snapshot_target_counts": totals,
        "projection": {"base": metrics(narrow_id), "url": metrics(wide_id)},
        "mergetree": {"relation": relation, "rows": int(rows(parts)[0]["rows"]),
                      "bytes_on_disk": int(rows(parts)[0]["bytes_on_disk"]), "insert": metrics(insert_id)},
        "repetitions_per_query": 5,
        "benchmark": median_metrics,
        "hybrid": {"cutoff": "2013-07-21", "groups": len(rows(hybrid)),
                   "hits": sum(int(row["hits"]) for row in rows(hybrid)),
                   "sha256": hashlib.sha256(hybrid.encode()).hexdigest()},
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(out.relative_to(ROOT))
    print("PASS: snapshot replay, projection, both engine reports, and hybrid parity")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python3 run_examples.py results/<run-id>/fixture.json")
    main(sys.argv[1])
