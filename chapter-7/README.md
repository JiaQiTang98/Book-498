# Chapter 7 · How to profile a query

[中文版](README.zh.md)

Why can a daily site report read fewer rows from Iceberg yet take longer than MergeTree? Use one Bash or Zsh terminal and Docker with Compose supporting `up --wait`. Start in the directory containing this README. The pinned images are ClickHouse 26.8.6.5 and MinIO. The first start may download images. No external data, catalog, previous chapter or locally installed ClickHouse is needed. No ports are published.

## 1. Small examples, Listings 7.1–7.13

Use [tools.md](tools.md) in one shell. Skip the first `cd chapter-7` if already here. Check the server version. After 7.7, paste 7.7a in the same shell. It reads the workers’ processor logs and excludes schema lookups. Match both worker IDs to the rows with `root = 0` in 7.7. Keep the cluster running for 7.14. To do only the daily report, skip straight to section 2.

**Optional shortcut.** Python 3.8+ and its standard library can run the small queries and checks.

```sh
docker compose up -d --wait
python3 examples.py results/tools
```

See `processes.txt`, `cluster.txt`, `worker-processors.txt`, `samples.txt` and `stacks.txt` under `results/tools`. The last file contains folded CPU stacks from 300 million rows. For the SVG, run `cp results/tools/stacks.txt cpu-folded.txt` and continue from the `fg_repo=` line of 7.13. Drawing uses curl, Perl and raw.githubusercontent.com. If sampling or downloading is unavailable, use Figure 7.1 and continue.

## 2. Daily report, Listings 7.14–7.25c

Run 7.14 once in your shell. Setup starts or reuses the coordinator, starts MinIO and replaces the lab tables in the chapter7 database. Run the second command only after you see `Chapter 7 ready` and the two `day_files` counts of 25 and 2.

```sh
sh setup.sh
docker compose exec coordinator clickhouse-client -d chapter7
```

The fixture recreates the six dates and report definition from Chapter 6 with deterministic synthetic visits. Only the July 15 file layout changes between the two Iceberg tables. A fresh object prefix is used on each setup. These are local lab credentials. Setup prints the checks below.

| Table | All rows | All files | July 15 files | Rows per file on July 15 |
| --- | ---: | ---: | ---: | ---: |
| lake_small | 300,000 | 35 | 25 | 2,000 |
| lake_compact | 300,000 | 12 | 2 | 25,000 |

If the only warnings mention `Delay accounting is not enabled` or `Linux transparent hugepages`, continue once you see `coordinator :)`. The lab does not require the kernel I/O wait counter. Leave the system settings alone. If setup fails or you get no prompt, check `docker compose --profile lake ps` and `docker compose logs --tail 60 coordinator storage`.

**Stay in this client.** Copy through the final semicolon, paste one complete block and press Enter. If Enter just adds a line and the entire block is present with no Query id yet, type `;` on the empty line and press Enter. If you see a Query id, wait for the prompt. Check A before repeating any timing statement. For terminals that cannot paste a block, use the automatic check below.

| File | Listings | Check |
| --- | --- | --- |
| [steps.sql](sql/steps.sql) | 7.15 then 7.16, once each | First site is 0 with 45 hits and 45 users. Expect same_report = 1. |
| steps.sql | 7.17, paste the block once | All ten queries are included. Rounds 2 and 4 already run in reverse order. Zero rows from FORMAT Null is expected. |
| [profile.sql](sql/profile.sql) | 7.18 (A) | Five runs per group. Compare read_rows and median_ms. |
| profile.sql | 7.19–7.21 | Find 7/37 in 7.19. Check that reader output and aggregation input both show 50,000 rows in 7.20. Find the reader name in 7.21. |
| profile.sql | 7.22 (B), 7.23 (C), 7.24 (D) | B and C each show 10 rows. Match by ID and check the last two cache columns in B. D shows 25 × 2,000 and 2 × 25,000. |
| steps.sql | Run 7.25a on its own. Wait for 1. | Paste the entire 7.25b block once. It already includes all five runs. |
| steps.sql | Run 7.25c once | Three summary rows with five runs each. NULL indicates that the value varied across requests. |
| profile.sql | Repeat B and C for details | Expect 15 rows each. A, B, C and 7.25c can all be repeated safely. |

[report.sql](sql/report.sql) is a template. [setup.sql](sql/setup.sql) defines the native table and the timed_runs view over system.query_log. [check.sql](sql/check.sql) checks the fixture. Setup handles all three files. Run `SHOW CREATE TABLE day_small;` in the client to see the query behind the small-file view.

### Following the 17 ms gap in Chapter 6

Open the [five saved pairs](evidence/ch6-runs.tsv) and the [first Iceberg timeline](evidence/ch6-timeline.tsv). Both readers delivered 50,000 rows and both queries returned three sites. MergeTree scanned 57,344 rows in a median of 2 ms. Iceberg scanned 50,000 in 19 ms. Median analysis times were 0.303 and 10.614 ms, while aggregate processor work was 0.295 and 0.310 ms. These are separate medians and work can overlap. Do not add them.

The first Iceberg request took 19 ms. Divide `from_start_us` by 1,000 to obtain elapsed milliseconds.

| Time from start | Logged event |
| --- | --- |
| 0.198 and 4.237 ms | Request table information from the REST catalog, then log the table location |
| 6.698–12.337 ms | Fetch table metadata JSON four times and the manifest list twice |
| 13.499 and 13.679 ms | Fetch two manifests |
| 16.131 and 17.357 ms | Log downloads of two Parquet files |

Eight metadata downloads accounted for 29,089 bytes. The two data files accounted for 416,300. Together they match the ten GETs and 445,389 bytes recorded. Across five runs the first Parquet download entry appeared at a median of 15.913 ms. Row counts miss the work of locating the files. These event times cannot isolate network waits or allocate each millisecond of the gap.

A [separate test on a Chapter 6 copy](evidence/ch6-cache.tsv) kept the snapshot fixed. Tags end in 0 for cache off or 1 for on. Skip warm-up round 0. The next six rounds alternate the order. Both settings opened two data files. With caching on, seven hits reduced GETs from ten to three and the median fell from 23 to 13 ms. That difference belongs to the new test. Chapter 7 uses MinIO directly and 1,000 synthetic sites to study file layout with warm metadata.

### The setting in 7.15 and the hits in 7.22

In 7.14, [setup.sql](sql/setup.sql) sets `use_iceberg_metadata_files_cache` to 1 before creating the tables. Setup and validation access the metadata. [ClickHouse 26.8.6.5](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.cpp#L940-L960) retains a cache reference when initializing a table’s metadata object. In 7.15 a different session requests 0. Compare the last two columns of the same Iceberg row in B.

- `requested_cache` comes from `Settings['use_iceberg_metadata_files_cache']`. Expect 0.
- `metadata_hits` comes from `ProfileEvents['IcebergMetadataFilesCacheHits']`. Positive counts confirm reuse. Zero alone cannot tell a disabled cache from one that missed.
- Check `ch7-small` first. After 7.25c repeat B to include `ch7-compact`. In [the book’s run](evidence/ch7-requests.tsv) each small-file query had 40 hits and opened 25 objects. Each compact query had 17 hits and opened two. The `id` is the eight-character prefix shown in B and C. Your IDs and timings will differ.

| At initialization | At query time | Small hits / GETs | Compact hits / GETs |
| --- | --- | --- | --- |
| 1 | 0 or 1 | 40 / 25 | 17 / 2 |
| 0 | 0 or 1 | 0 / 65 | 0 / 19 |

These are [separate tests on the same files](evidence/ch7-binding.tsv). The tag records the initialization setting under `create` and the query setting under `read`. The last digit identifies the repetition. See also [two fresh setups](evidence/ch7-init.tsv). The exact counts depend on the layout and read path. To test disabling metadata caching, use a separate lab copy and Compose project name. **Replace** the initialization value 1 with 0 and restart at 7.14. Keep 0 in 7.15. The supplied `verify.py` checks the warm case. Use A, B, C and 7.25c for the separate experiment. Leave system caches alone.

If B reports unknown columns, the old `timed_runs` view may still be in place. Save any results you need, leave the old client and rerun both lines of 7.14 using this package. Restart at 7.15.

### Three row counts in 7.20

1. Follow the output of `ReadFromObjectStorage` and the input of `Aggregating`. Both show 50,000 rows. Aggregation produced 1,000 groups.
2. The top `Read` line uses [SelectedRows for the inner SELECT](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Interpreters/InterpreterExplainQuery.cpp#L1373-L1416). In the [independent trace](evidence/ch7-trace.tsv), `check7-S` has 25 increments of 2,000 rows each at both the inner and outer layers, totaling 100,000. In `check7-ES` and `check7-ESplus` the outer count also includes 37 and 56 lines of plan output. Aggregation received the input once. Use B for S3 bytes.
3. The client’s `Processed` line follows progress. The short plan adds 37 lines to 50,000 rows, making 50,037, displayed as 50.04 thousand.

**Optional** After 7.20 and before disconnecting, paste [row_counts.sql](sql/row_counts.sql) into the same client. Its tags are separate from the timed queries. Repeating it shows the latest request per tag. See the [recorded results](evidence/ch7-counts.tsv).

| Request | read_rows | result_rows | SelectedRows for the whole request | opened |
| --- | ---: | ---: | ---: | ---: |
| Report | 50,000 | 1,000 | 100,000 | 25 |
| Short plan | 50,037 | 37 | 100,037 | 25 |
| Detailed plan | 50,056 | 56 | 100,056 | 25 |

The plan grew by 19 lines, progress grew by 19 rows and the object count stayed the same. The summary is captured before plan text is emitted. Plan length depends on version and display options. For ordinary timed reports use `read_rows` in A or B. Neither halving nor subtracting result counts is a general correction.

### Interpreting differences

- If the session closes, reconnect with the second command of 7.14. Start at 7.15 to recreate the two temporary tables and restart timing. No reload is needed. A new window excludes earlier runs. Avoid running two timing sessions concurrently.
- Stop on a failed equality check. Check the database and whether the fixture was rebuilt. If a batch stops partway through or a count looks wrong, recheck A. If still wrong, reconnect and restart at 7.15 to preserve the order. If B or C is incomplete, repeat A first to flush logs. The displayed IDs are prefixes. C joins full IDs.
- For this fixture expect 50,000 rows delivered by the readers. MergeTree normally scans 57,344 rows across seven granules. Iceberg skips ten files in both layouts and opens 25 or 2. Check D if these differ. GET counts and timings can vary. A faster run is not a correctness check.
- The two Iceberg copies use the same sorted visits. Writing different batch sizes also changes file metadata and may change encoded bytes. This comparison does not measure a fixed cost per GET or reconstruct the original Chapter 6 timings.

### Optional independent check and cleanup

Leave the client with Ctrl+D. In the chapter-7 directory run `python3 verify.py` to run 7.15–7.25c automatically in a new session. It checks equality, layout, order, reads, metadata hits and request IDs and prints a three-row summary. Timings can differ from the manual run. To remove the lab containers, run `docker compose --profile lake down`. To remove this lab’s anonymous data volumes too, use `docker compose --profile lake down -v` instead.
