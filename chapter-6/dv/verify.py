import argparse
import csv
import json
from pathlib import Path
from urllib.parse import unquote, urlsplit


USER_FILES = Path("/var/lib/clickhouse/user_files")


def relative_path(uri):
    location = urlsplit(uri)
    if location.scheme not in ("", "file") or location.netloc:
        raise ValueError(f"Expected a local file, got {uri}")
    return str(Path(unquote(location.path)).relative_to(USER_FILES))


def read_tsv(path):
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle, delimiter="\t"))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def verify(run_dir, fixture):
    ids = {}
    for name in ("parquet", "before", "after", "latest", "before-replay"):
        ids[name] = [int(row["id"]) for row in read_tsv(run_dir / f"{name}.tsv")]
    require(ids["parquet"] == list(range(101, 107)), f"Unexpected physical Parquet rows: {ids['parquet']}")
    require(ids["before"] == ids["before-replay"] == ids["parquet"], "Pre-delete snapshot did not replay")
    require(ids["after"] == ids["latest"] == [101, 103, 104, 106], "Deleted rows leaked into the table scan")

    vectors = read_tsv(run_dir / "puffin.tsv")
    require(len(vectors) == 1, f"Expected one decoded vector, got {vectors}")
    vector = vectors[0]
    require(vector["referenced_data_file"] == fixture["data_file"], "Vector targets a different data file")
    positions = json.loads(vector["deleted_rows"])
    require(positions == [1, 4] and len(positions) == fixture["puffin_deleted_rows"],
            f"Unexpected zero-based positions: {positions}")
    deleted_ids = [ids["parquet"][pos] for pos in positions]
    require(deleted_ids == [102, 105] and sorted(set(ids["before"]) - set(ids["after"])) == deleted_ids,
            "Puffin positions do not explain the snapshot difference")
    version = (run_dir / "clickhouse-version.txt").read_text().strip()
    require(version.startswith("26.10."), f"Expected ClickHouse 26.10, got {version}")

    summary = {
        **fixture,
        "clickhouse_version": version,
        "parquet_ids": ids["parquet"],
        "before_ids": ids["before"],
        "after_ids": ids["after"],
        "latest_ids": ids["latest"],
        "before_replay_ids": ids["before-replay"],
        "deleted_positions": positions,
        "deleted_ids": deleted_ids,
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"PASS: {version} returned {len(ids['before'])} rows before and {len(ids['after'])} after")
    print(f"PASS: raw Parquet still has six rows; Puffin positions {positions} map to IDs {deleted_ids}")
    print("PASS: latest equals the post-delete snapshot; the pre-delete snapshot still replays")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--client-parameters", action="store_true")
    args = parser.parse_args()
    if args.client_parameters:
        marker = "CH6_DV_FIXTURE="
        records = [line[len(marker):] for line in (args.run_dir / "writer.log").read_text().splitlines()
                   if line.startswith(marker)]
        require(len(records) == 1, "Expected one fixture record in writer.log")
        fixture = json.loads(records[0])
        (args.run_dir / "fixture.json").write_text(json.dumps(fixture, indent=2) + "\n")
        print(fixture["snapshot_before"], fixture["snapshot_after"], fixture["table_path"],
              relative_path(fixture["data_file"]), relative_path(fixture["puffin_file"]), sep="\t")
    else:
        verify(args.run_dir, json.loads((args.run_dir / "fixture.json").read_text()))


if __name__ == "__main__":
    main()
