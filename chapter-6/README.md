# Chapter 6 · Data Lake Integration

Query a real ClickBench sample in an Iceberg table through two ClickHouse access paths. Then measure how the Iceberg partition-pruning setting changes the files that ClickHouse opens. The lab runs on a Docker Compose network with ClickHouse 26.8.6.5, an Iceberg REST Catalog, and MinIO.

## Run the lab

Use Bash, Python 3, and Docker with the Compose plugin. The service images and the writer base image support x86-64 and ARM64. The first run pulls the images, builds the Python writer, and reads selected columns from public ClickBench Parquet shards.

```bash
git clone https://github.com/JiaQiTang98/Book-498.git
cd Book-498/chapter-6
bash run.sh
```

The script prints a result directory such as `results/20261128T020000Z/`. You can provide a unique directory name by running `bash run.sh my-run`. The Compose project keeps the table and snapshots in named volumes, so subsequent runs reuse the fixture. Run `docker compose stop` to pause the services. Use a distinct `COMPOSE_PROJECT_NAME` to run a separate lab on the same machine.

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

The script pins the snapshot, query text, date, and settings, then runs three pairs while toggling `use_iceberg_partition_pruning`. It disables the query condition cache in both modes to isolate the Iceberg file-selection step. The target partition holds two data files. The lab checks that pruning skips the ten remaining files and that all result sets match.

The script then repeats both modes with a warmed query condition cache. Both modes can end up opening two data files. Compare `iceberg_candidate_objects`, `object_storage_opened_objects`, and `query_condition_cache_hits` in `query-log.tsv` to see where each mode eliminates files. Use `s3_read_bytes` to measure bytes read from object storage.

| Output | Contents |
|---|---|
| `fixture.json` | ClickBench source slices, snapshot ID, and file layout |
| `path.tsv`, `catalog.tsv`, `on-*.tsv`, `off-*.tsv`, `cache-*.tsv`, `control.tsv` | Query outputs |
| `query-log.tsv`, `summary.json`, `checks.txt` | Per-query measurements, summary, and verification |

The object-storage credentials in the examples are local lab values. The Compose configuration publishes zero host ports.

## Run the remaining chapter examples

Keep the services running after the first script. Replace the example result directory with the one from your run.

```bash
python3 run_examples.py results/my-run/fixture.json
```

The script replays the first and second snapshots, compares two column projections, and loads the complete snapshot into a new `MergeTree` table. It runs the same day and month reports on both engines and checks the combined Iceberg and MergeTree report against the all-Iceberg result. The `results/examples-*/` directory contains the query log, result sets, and medians from five runs per engine and query.
