# Chapter 6 · Data Lake Integration

Query a ClickBench sample through two Iceberg access paths. Measure partition and file-bound pruning, replay a snapshot, compare with MergeTree, and validate a report that combines both tables. The main lab uses ClickHouse 26.8.6.5, an Iceberg REST Catalog, and MinIO. A separate lab uses ClickHouse 26.10 to verify Iceberg v3 deletion vectors.

## Run the lab

From the Book-498 repository root or the directory created by extracting the companion ZIP, run these commands in Bash. You need Python 3 and Docker with the Compose plugin. The service images and writer base image support x86-64 and ARM64. The first run pulls images, builds the writer, and reads selected columns from public ClickBench Parquet shards.

```bash
cd chapter-6
run_id="$(date -u +%Y%m%dT%H%M%S)-$$"
bash run.sh "$run_id"
run_dir="${CH6_RESULTS_DIR:-results}/$run_id"
python3 run_examples.py "$run_dir/fixture.json"
```

Each run needs a fresh result directory. The `book498-ch6-revised` Compose project keeps the table and snapshots in named volumes, so subsequent runs can reuse the fixture. Run `docker compose stop` to pause the services. Set `COMPOSE_PROJECT_NAME` to run a separate lab on the same machine.

## Fixture and queries

The writer selects 50,000 rows for each of six dates. It preserves `EventDate`, `CounterID`, `UserID`, and `URL` from ClickBench. The Iceberg v2 table has 300,000 rows in 12 Parquet files, with two files per `EventDate` partition. The source shards, row groups, and generated snapshot IDs are recorded in `fixture.json`.

| SQL | What to look for |
|---|---|
| [00_create_catalog.sql](sql/00_create_catalog.sql) and [01_verify_catalog.sql](sql/01_verify_catalog.sql) | Create a `DataLakeCatalog` database, then list and describe `analytics.hits`. |
| [02_path_query.sql](sql/02_path_query.sql) and [03_catalog_query.sql](sql/03_catalog_query.sql) | Count hits and distinct users by `CounterID` for July 15, 2013. The `icebergS3` path and the catalog table produce identical results. |
| [04_query_log.sql](sql/04_query_log.sql) | Read execution metrics for the lab query IDs, including candidate objects, objects opened, and S3 bytes read. |
| [05_no_date_control.sql](sql/05_no_date_control.sql) | Run the aggregate across the full table. With no date predicate, partition pruning skips zero files. |

After a successful run, you can execute the SQL files individually. Replace the example directory below with the one printed by the script.

```bash
run_dir=results/my-run
snapshot=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["snapshot_id"])' "$run_dir/fixture.json")
day=2013-07-15
ch() { docker compose exec -T clickhouse clickhouse-client "$@"; }

ch --multiquery < sql/00_create_catalog.sql
ch --multiquery < sql/01_verify_catalog.sql
ch --iceberg_snapshot_id="$snapshot" --param_day="$day" < sql/02_path_query.sql
ch --iceberg_snapshot_id="$snapshot" --param_day="$day" < sql/03_catalog_query.sql
```

## Read the comparison

The script pins the snapshot, query text, date, and settings. It warms each mode once, then runs three pairs while toggling `use_iceberg_partition_pruning`. Both modes disable the query result, condition, filesystem, and Iceberg metadata file caches, plus the Parquet row-group statistics, Bloom filter, dictionary, and page-index pruning switches. The lab checks that the date predicate skips ten files by partition value and that the result sets match.

The script then repeats both modes with a warmed query condition cache. Both modes can end up opening two data files. Compare `iceberg_candidate_objects`, `object_storage_opened_objects`, and `query_condition_cache_hits` in `query-log.tsv` to see where each mode eliminates files. Use `s3_read_bytes` to measure bytes read from object storage.

| Output | Contents |
|---|---|
| `fixture.json` | ClickBench source slices, snapshot ID, and file layout |
| `path.tsv`, `catalog.tsv`, `on-*.tsv`, `off-*.tsv`, `cache-*.tsv`, `control.tsv` | Query outputs |
| `query-log.tsv`, `summary.json`, `checks.txt` | Per-query measurements, summary, and verification |

The object-storage credentials in the examples are local lab values. The Compose configuration publishes zero host ports.

## Read the remaining checks

Keep the services running after `run.sh`. Pass its `fixture.json` to `run_examples.py` as shown above. The script replays a snapshot, compares two column projections, and loads the complete snapshot into a fresh `MergeTree` table. It runs day and month reports on both engines. For each report and engine, it saves five measured runs after warming up the query.

| SQL | What the check verifies |
|---|---|
| [06_report.sql](sql/06_report.sql) | The saved snapshot replays byte for byte. The complete snapshot adds 25,000 July 15 visits. |
| [07_url_projection.sql](sql/07_url_projection.sql) | Reading an extra column leaves the shared output columns unchanged. |
| [08_create_mergetree.sql](sql/08_create_mergetree.sql) and [09_load_mergetree.sql](sql/09_load_mergetree.sql) | The native copy loads all fixture rows from the pinned snapshot. |
| [10_hybrid_report.sql](sql/10_hybrid_report.sql) | Both branches stay within the requested window. The script checks the spanning month, two one-sided windows, both cutoff endpoints, and an empty window. Each full output matches an all-Iceberg report. |
| [11_file_bounds.sql](sql/11_file_bounds.sql) | A filter on `CounterID = 17` returns 9 visits and 5 distinct users in both modes. When Iceberg pruning is enabled, manifest min/max skips 11 files and partition-value pruning skips zero. |

The script writes output to `results/examples-*/`. The summary records visit totals and checksums for all six hybrid windows, file-bound counters, and per-engine medians.

## Inspect an Iceberg deletion vector

The 26.8 build reads the standalone Puffin test file published by ClickHouse. Run this optional check from the lab directory with the services running and access to GitHub's public raw-file host.

```bash
sample_url='https://raw.githubusercontent.com/ClickHouse/ClickHouse/693dee22dda0d7ff23343c326754ccfc24f3237f/tests/queries/0_stateless/data_puffin/file_properties_ok.puffin'
docker compose exec -T clickhouse clickhouse-client \
  --param_sample_url="$sample_url" < sql/12_inspect_puffin.sql
```

The result contains `/data/table/part-00000.parquet` and zero-based row positions `[2,5]`. ClickHouse 26.10 introduced applying these vectors during scans of Iceberg v3 tables. See the [26.8 release notes](https://clickhouse.com/blog/clickhouse-release-26-08#puffin-file-format) and the [26.10 release presentation](https://presentations.clickhouse.com/2026-release-26.10/#iceberg-v3-deletion-vectors).

## Verify Iceberg v3 deletion vectors end to end

From `chapter-6`, run the separate experiment:

```bash
bash dv/run.sh
```

The first run fetches pinned Docker images and a checksum-pinned Apache Iceberg 1.10.1 runtime from Maven Central. Spark 4.0.1 creates a v3 table, writes IDs 101 through 106 into one Parquet file, and deletes IDs 102 and 105 with `write.delete.mode=merge-on-read`. The writer checks that the delete creates a child snapshot, preserves the original Parquet path and bytes, and commits a Puffin blob referencing that file.

ClickHouse 26.10.12.13 scans the table via `icebergLocal`. The run verifies each result in the table below.

| Check | Expected IDs or positions |
|---|---|
| Raw Parquet and the pre-delete snapshot S0 | 101, 102, 103, 104, 105, 106 |
| Post-delete snapshot S1 and the unpinned scan | 101, 103, 104, 106 |
| Replay of S0 after reading S1 | 101, 102, 103, 104, 105, 106 |
| Puffin positions and the IDs they reference | Positions 1 and 4, IDs 102 and 105 |

The script saves the observed snapshot IDs, file SHA-256, raw TSVs, and checks in `results/dv-*/`. Each run creates and removes its own Compose project and temporary warehouse. The main ClickBench lab can run independently.

## Recorded verification

The companion ZIP includes one recorded run of each check.

- `results/revised-20261128/` contains the partition pruning logs and source parity checks.
- `results/examples-20261128T033731Z-eb88c7/` contains replay, engine comparisons, file bounds, and six hybrid windows.
- `results/puffin-format/` contains the standalone Puffin result on 26.8.
- `results/dv-20261128-e2e/` contains the end-to-end v3 check on 26.10.
