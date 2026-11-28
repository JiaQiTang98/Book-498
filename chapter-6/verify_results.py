import csv
import hashlib
import json
import statistics
import sys
from pathlib import Path


def tsv(path):
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle, delimiter="\t"))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def verify(run_dir, day, query_prefix):
    fixture = json.loads((run_dir / "fixture.json").read_text())
    target = next(partition for partition in fixture["partition_layout"] if partition["event_date"] == day)
    expected_skipped = fixture["total_files"] - target["files"]
    comparison_ids = {
        f"{query_prefix}{round_number}-{mode}"
        for round_number in ("01", "02", "03")
        for mode in ("off", "on")
    }
    cache_ids = {f"{query_prefix}cache-{mode}" for mode in ("off", "on")}
    control_id = f"{query_prefix}control"
    log = tsv(run_dir / "query-log.tsv")
    by_id = {row["query_id"]: row for row in log}
    require(
        len(log) == len(by_id) and set(by_id) == comparison_ids | cache_ids | {control_id},
        f"Unexpected query log rows: {log}",
    )
    require(
        {row["snapshot_setting"] for row in log} == {fixture["snapshot_id"]},
        "All queries must pin the fixture snapshot",
    )
    require(
        len({by_id[query_id]["normalized_query_hash"] for query_id in comparison_ids | cache_ids}) == 1,
        "The pruning queries must share a normalized query hash",
    )

    expected_output = (run_dir / "path.tsv").read_bytes()
    require((run_dir / "catalog.tsv").read_bytes() == expected_output, "Path and catalog results differ")
    rows = tsv(run_dir / "path.tsv")
    require(rows and sum(int(row["hits"]) for row in rows) == target["rows"], "Unexpected target row count")
    control = tsv(run_dir / "control.tsv")
    require(sum(int(row["hits"]) for row in control) == fixture["total_rows"], "Unexpected control row count")

    def check_comparison(row, output, setting, skipped, condition_cache):
        require(output.read_bytes() == expected_output, f"Result mismatch: {output.name}")
        require(row["partition_pruning_setting"] == setting, f"Wrong pruning setting in {row}")
        require(row["query_condition_cache_setting"] == condition_cache, f"Wrong condition-cache setting in {row}")
        require(int(row["iceberg_partition_pruned_files"]) == skipped, f"Wrong skipped file count in {row}")
        require(int(row["iceberg_candidate_objects"]) == fixture["total_files"] - skipped, f"Wrong candidate count in {row}")
        require(int(row["iceberg_minmax_pruned_files"]) == 0, f"Unexpected manifest min/max pruning in {row}")

    groups = {"off": [], "on": []}
    for round_number in ("01", "02", "03"):
        for mode, setting, skipped in (("off", "0", 0), ("on", "1", expected_skipped)):
            row = by_id[f"{query_prefix}{round_number}-{mode}"]
            check_comparison(row, run_dir / f"{mode}-{round_number}.tsv", setting, skipped, "0")
            require(
                int(row["object_storage_opened_objects"]) == fixture["total_files"] - skipped,
                f"Wrong opened object count in {row}",
            )
            groups[mode].append(row)
        off, on = groups["off"][-1], groups["on"][-1]
        require(int(on["s3_read_bytes"]) < int(off["s3_read_bytes"]), f"Expected fewer S3 bytes in round {round_number}")

    warm_cache = {}
    for mode, setting, skipped in (("off", "0", 0), ("on", "1", expected_skipped)):
        row = by_id[f"{query_prefix}cache-{mode}"]
        check_comparison(row, run_dir / f"cache-{mode}.tsv", setting, skipped, "1")
        require(int(row["object_storage_opened_objects"]) == target["files"], f"Warm cache did not limit opened objects: {row}")
        require(
            int(row["query_condition_cache_hits"]) == expected_skipped - skipped,
            f"Unexpected condition-cache hits in {row}",
        )
        warm_cache[mode] = row
    require(warm_cache["off"]["s3_read_bytes"] == warm_cache["on"]["s3_read_bytes"], "S3 bytes differ with a warm condition cache")

    control_log = by_id[control_id]
    require(
        control_log["partition_pruning_setting"] == "1"
        and control_log["query_condition_cache_setting"] == "0"
        and int(control_log["iceberg_partition_pruned_files"]) == 0
        and int(control_log["object_storage_opened_objects"]) == fixture["total_files"],
        "The all-partitions control must report zero pruned files",
    )
    require(
        int(control_log["read_rows"]) == fixture["total_rows"],
        "The all-partitions control must read the fixture row count",
    )

    metrics = (
        "query_duration_ms", "read_rows", "read_bytes", "iceberg_partition_pruned_files",
        "iceberg_minmax_pruned_files", "iceberg_candidate_objects", "object_storage_opened_objects",
        "query_condition_cache_hits", "parquet_metadata_cache_hits", "s3_get_object_calls", "s3_read_bytes",
    )
    summary = {
        "snapshot_id": fixture["snapshot_id"],
        "target_day": day,
        "fixture_rows": fixture["total_rows"],
        "fixture_data_files": fixture["total_files"],
        "target_partition_rows": target["rows"],
        "target_partition_files": target["files"],
        "result_groups": len(rows),
        "result_sha256": hashlib.sha256(expected_output).hexdigest(),
        "expected_pruned_files": expected_skipped,
        "runs_per_setting": 3,
        "median_metrics": {
            mode: {metric: statistics.median(int(row[metric]) for row in group) for metric in metrics}
            for mode, group in groups.items()
        },
        "condition_cache_on_after_warmup": {
            mode: {metric: int(row[metric]) for metric in metrics}
            for mode, row in warm_cache.items()
        },
        "no_date_control": {metric: int(control_log[metric]) for metric in metrics},
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("PASS: path, catalog, and all eight pruning results match byte for byte")
    print("PASS: all eight pruning queries used the same snapshot and normalized query hash")
    print(f"PASS: no-pruning runs skipped 0 files; pruning runs skipped {expected_skipped}")
    print("PASS: manifest min/max pruning was 0 in all runs, and S3 bytes fell in all three isolated pairs")
    print("PASS: with a warm query condition cache, both settings opened only the target data files")
    print("PASS: enabling pruning without the date predicate skipped 0 files and read all fixture rows")
    print(f"Result: {len(rows)} groups / {target['rows']} matching rows / SHA-256 {summary['result_sha256']}")
    print("Pruning\tOpened objects (median)\tS3 bytes (median)")
    for mode, values in summary["median_metrics"].items():
        print(f"{mode}\t{values['object_storage_opened_objects']}\t{values['s3_read_bytes']}")


if __name__ == "__main__":
    verify(Path(sys.argv[1]), sys.argv[2], sys.argv[3])
