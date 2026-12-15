# Chapter 7 · How to Profile Your Query

[中文版](README.zh.md)

In Chapter 6, MergeTree scanned 57,344 rows for a daily report in a median of 2 ms. Iceberg scanned just 50,000 rows and took 19 ms. Would combining small files help? We’ll start with the evidence from those queries.

| Goal | Start here | What you need |
| --- | --- | --- |
| Investigate the 17 ms gap | [Five query pairs](evidence/ch6-runs.tsv) and the [first Iceberg timeline](evidence/ch6-timeline.tsv) | Just the saved files |
| Practice tracing queries | [Listings 7.1–7.13](tools.md) | A shell and Docker |
| Compare 25 small files with two larger files | Listing 7.14 below | A shell and Docker. You can skip the earlier examples. |

## Investigate the 17 ms gap

### Did counting visitors slow down the report?

In the [five query pairs](evidence/ch6-runs.tsv), both queries count visits and distinct visitors for the same day. Group the rows by the table name at the end of the query ID. The `ms` column already uses milliseconds. Divide the times ending in `_us` by 1,000 to convert them to milliseconds.

| Median of five runs | MergeTree | Iceberg |
| --- | ---: | ---: |
| Server time, `ms` | 2 ms | 19 ms |
| Query analysis, `analysis_us` | 0.303 ms | 10.614 ms |
| Total reader work, `readers_us` | 0.425 ms | 7.725 ms |
| Total aggregation work, `agg_us` | 0.295 ms | 0.310 ms |

Both queries sent 50,000 rows to aggregation and returned three sites. Aggregation took almost the same time. Query analysis alone differed by about 10 ms. Each row has its own median and processors can work concurrently, so keep these numbers separate.

### Why did two data files take ten GETs?

In the [first Iceberg timeline](evidence/ch6-timeline.tsv), `from_start_us` measures microseconds since the query began. The first data row in the five pairs gives the corresponding `q.query_id`.

| Time from start | Logged event |
| --- | --- |
| 0.198 and 4.237 ms | Requested table details from the REST catalog, then logged the table location |
| 6.698–12.337 ms | Fetched the table metadata JSON four times and the manifest list twice |
| 13.499 and 13.679 ms | Fetched two manifests to locate the data files |
| 16.131 and 17.357 ms | Logged downloads of two Parquet data files |

Eight metadata downloads accounted for 29,089 bytes and two data files added 416,300 bytes. Together they match the 445,389 bytes in `s3_B`. Across five runs the first Parquet download appeared at a median of 15.913 ms. The timestamps identify the work that preceded the first download, but they can’t isolate network waits.

**A separate test we ran.** In [six rounds on a copy of the Chapter 6 setup](evidence/ch6-cache.tsv), we held the snapshot fixed. Tags end in 0 for cache off and 1 for on. Skip warm-up round 0. The remaining six rounds alternate the order. Both settings opened two data files. With caching on, seven hits per query reduced GETs from ten to three and the median fell from 23 to 13 ms. This comparison has its own baseline. It can’t tell us how much of the original 17 ms went into metadata.

## Practice tracing queries (7.1–7.13)

Use one Bash or Zsh shell and Docker Compose with `up --wait`. Run commands in the `chapter-7` directory containing this guide. Docker may download the pinned ClickHouse 26.8.6.5 and MinIO images on first use. The lab publishes no host ports. You don’t need a local ClickHouse installation.

Run the blocks in [tools.md](tools.md) in order. Skip the first `cd` if you’re already in `chapter-7`. To repeat a logged query, first refresh the ID prefix with the `demo=` line in 7.1. Keep the same prefix within each pair of listings that share an ID (7.5 and 7.6, 7.7 and 7.7a, 7.12 and 7.13).

- **7.4** Watch execution and waiting overlap during one sleep. Then compare `agg_us` in the Chapter 6 records.
- **7.5–7.6** Count three million different numbers as visitor IDs. Compare the [memory samples](evidence/ch7-memory.tsv) with the [thread records](evidence/ch7-threads.tsv) from the same run. Between the third and fourth samples, usage fell from about 132 MB to 23 MB while the peak rose to about 172 MB. Your samples may catch a different part of the run.
- **7.7–7.7a** Match both worker IDs to the two records with `root = 0`.
- **7.9–7.11** Follow two selected granules through the scan of roughly 2,048 rows to the 1,024 rows that pass the filter.
- **7.12–7.13** Switch to hashing 300 million numbers. Plotting the CPU stacks requires curl, Perl, and access to raw.githubusercontent.com. If sampling or downloading is unavailable, read Figure 7.1 and continue to 7.14.

Python 3.8 or newer can run the small queries and checks automatically. The script uses only the standard library.

```sh
docker compose up -d --wait
python3 examples.py results/tools
```

Look under `results/tools` for `processes.txt`, `metrics.txt`, `threads.txt`, `cluster.txt`, `worker-processors.txt`, `samples.txt`, and `stacks.txt`. To plot the captured stacks, run `cp results/tools/stacks.txt cpu-folded.txt` and continue from the `fg_repo=` line of 7.13.

## Run the daily report (7.14–7.25c)

Chapter 6 already had two files for that day. Now we’ll use synthetic visits to see how file layout affects a query with warm metadata. The lab accesses MinIO directly. You can leave the Chapter 6 catalog offline and skip downloading its data. Use Docker Compose with `up --wait` and a Bash or Zsh shell in `chapter-7`.

```sh
sh setup.sh
docker compose exec coordinator clickhouse-client -d chapter7
```

Run the first line of 7.14 first. It starts or reuses the coordinator and MinIO, rebuilds the lab tables in `chapter7`, and writes to a fresh object prefix. The storage credentials are for this local lab only. Check the `day_files` values of 25 and 2. Run the second line after you see `Chapter 7 ready`.

| Table | Total rows | Total files | July 15 files | Rows per July 15 file |
| --- | ---: | ---: | ---: | ---: |
| lake_small | 300,000 | 35 | 25 | 2,000 |
| lake_compact | 300,000 | 12 | 2 | 25,000 |

**Once you see `coordinator :)`, use that client for the entire table below.** Paste one SQL block through its final semicolon and press Enter. The session holds your start time and reference report. If you disconnect, restart the measurements at 7.15.

| Listings | Copy from | What to check |
| --- | --- | --- |
| 7.15, 7.16 | [steps.sql](sql/steps.sql) | Run each once. Site 0 has 45 visits and 45 distinct visitors. Expect `same_report = 1`. |
| 7.17 | [steps.sql](sql/steps.sql) | Run the block once. It contains all five pairs, with rounds 2 and 4 reversed. Zero rows from `FORMAT Null` is expected. |
| 7.18 | [profile.sql](sql/profile.sql) | Expect five runs per group. Compare `median_ms` and the scan counts. |
| 7.19–7.21 | [profile.sql](sql/profile.sql) | Find `Granules: 7/37`. Follow 50,000 rows from the Iceberg reader to aggregation. Identify the reader by name. |
| 7.22, 7.23 | [profile.sql](sql/profile.sql) | Each returns ten rows. Follow one `ch7-small` ID across the file counts, cache hits, reader times, and output rows. |
| 7.24 | [profile.sql](sql/profile.sql) | Check the two layouts of 25 × 2,000 and 2 × 25,000. |
| 7.25a, 7.25b | [steps.sql](sql/steps.sql) | Run 7.25a on its own. Once `same_report = 1`, run the entire 7.25b block once. |
| 7.25c | [steps.sql](sql/steps.sql) | Expect three groups of five. A `NULL` in the last three columns indicates variation within a group. Repeat 7.22 and 7.23 to see all 15 requests. |

The setup script uses [report.sql](sql/report.sql) as a template, [setup.sql](sql/setup.sql) to create the native table and `timed_runs` view, and [check.sql](sql/check.sql) to validate the data. To inspect the report behind the small-file view, run `SHOW CREATE TABLE day_small;`.

### Read your results

In the [15 timed queries from the book](evidence/ch7-requests.tsv), MergeTree scanned 57,344 rows in a median of 3 ms. Both Iceberg layouts scanned 50,000 rows. Switching from 25 files to two reduced the median from 15 ms to 10 ms and the bytes read from 332,737 to 265,998. Encoding and metadata organization also changed. The 5 ms difference can’t give us a cost per GET.

Look at `ch7-small` in 7.22. The column `requested_cache` comes from `Settings['use_iceberg_metadata_files_cache']` and should show 0. The column `metadata_hits` comes from `ProfileEvents['IcebergMetadataFilesCacheHits']`. A positive count confirms reuse. A zero can also mean the cache was enabled but missed. Repeat 7.22 after 7.25c to include `ch7-compact`. In the book, the two layouts had 40 and 17 hits per request and opened 25 and two files, respectively.

Why are there hits with the setting at 0? In 7.14, [setup.sql](sql/setup.sql) sets it to 1 before creating the tables. Setup and validation warm the cache. [ClickHouse 26.8.6.5](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.cpp#L940-L960) keeps a reference to the cache when it initializes the table’s metadata object. Changing the setting to 0 in another session in 7.15 leaves those tables able to use the cache.

### A separate test with caching off from the start

Leave the main lab as it is. We tried [four combinations on the same files](evidence/ch7-binding.tsv). The tag records the initialization setting under `create`, the query setting under `read`, and a repetition number at the end. See also the [two fresh setups](evidence/ch7-init.tsv).

| At initialization | At query time | Small files, hits / GETs | Larger files, hits / GETs |
| --- | --- | --- | --- |
| 1 | 0 or 1 | 40 / 25 | 17 / 2 |
| 0 | 0 or 1 | 0 / 65 | 0 / 19 |

To try this independently, copy the lab directory and run `export COMPOSE_PROJECT_NAME=book498-ch7-cold` in a new shell. In the copy of `sql/setup.sql`, change `use_iceberg_metadata_files_cache = 1` to 0. Start at 7.14 and leave the 0 in 7.15. Check 7.18, 7.22, 7.23, and 7.25c manually. The supplied `verify.py` checks the warm setup. Clean up the copy’s containers in the new shell when done.

## Optional exercise on the three row counts in 7.20

1. The output of `ReadFromObjectStorage` and the input of `Aggregating` both show 50,000 rows. Aggregation produces 1,000 groups.
2. The top `Read` line uses [SelectedRows for the inner SELECT](https://github.com/ClickHouse/ClickHouse/blob/v26.8.6.5-lts/src/Interpreters/InterpreterExplainQuery.cpp#L1373-L1416). In the [independent trace](evidence/ch7-trace.tsv), `check7-S` has 25 increments of 2,000 rows at each of two layers. The total is 100,000. Aggregation received the rows once.
3. The client’s `Processed` count includes 37 lines of plan text. The sum of 50,000 and 37 is 50,037, displayed as 50.04 thousand.

After 7.20 and before disconnecting, paste [row_counts.sql](sql/row_counts.sql) into the same client. Its tags keep these queries out of the timed groups. You can repeat it to see the latest request per tag. Compare the last three rows with the [saved results](evidence/ch7-counts.tsv).

| Request | read_rows | result_rows | SelectedRows for the whole request | opened |
| --- | ---: | ---: | ---: | ---: |
| Report | 50,000 | 1,000 | 100,000 | 25 |
| Short plan | 50,037 | 37 | 100,037 | 25 |
| Detailed plan | 50,056 | 56 | 100,056 | 25 |

The summary is captured before plan text is emitted. The full request includes that text. When the plan grew by 19 lines, `read_rows` also grew by 19. Plan length depends on the version and display options. For ordinary timed reports, read `read_rows` in 7.18 or 7.22. The ratios and differences above are specific to this example.

## Troubleshooting

| Symptom | What to do |
| --- | --- |
| `Delay accounting is not enabled` or `Linux transparent hugepages` warning | Continue at `coordinator :)`. The lab doesn’t need kernel I/O wait counts. Leave system settings alone. |
| Setup fails or no prompt appears | Check `docker compose --profile lake ps` and `docker compose logs --tail 60 coordinator storage` in the shell. |
| Enter only adds a line | If the whole block is present and there’s no `Query id` yet, type `;` on the empty line and press Enter. If a query ID has appeared, wait for the prompt. |
| Disconnected client | Reconnect with the second line of 7.14. Start at 7.15 to recreate the temporary tables and restart timing. The new start time excludes older runs. Avoid concurrent timing sessions. |
| `same_report = 0` | Stop before timing. Check that you’re in `chapter7` and whether another client rebuilt the tables. If so, reconnect and restart at 7.15. |
| Unsure whether a timing block ran or a count is wrong | Repeat 7.18. If the count is still wrong, reconnect and restart at 7.15 to preserve the run order. |
| Missing rows in 7.22 or 7.23 | Repeat 7.18 to flush logs, then recheck both listings. They display eight-character prefixes. The join uses full IDs. |
| Unknown column in 7.22 | An older `timed_runs` view may lack the cache columns. Save any results you need, exit the client, and repeat 7.14 with this package. |
| Fewer than two memory samples | Refresh `demo` in 7.1. Shorten the sampling interval in 7.5 and retry. Use that same ID for 7.6. |
| Larger files took longer | Check layouts in 7.24, opened files and cache hits in 7.22, and 50,000 output rows in 7.23. Timings and GET counts can vary. Speedup is not a pass condition. |

## Independent check and cleanup

Press Ctrl+D at an empty prompt to exit the client. After setup, run `python3 verify.py` in the local `chapter-7` directory to run 7.15–7.25c in a fresh session. It checks report equality, order, query IDs, row counts, file counts, and cache hits, then prints a three-row summary. Its timings may differ from yours.

Run `docker compose --profile lake down` to remove the lab containers. To remove this lab’s anonymous data volumes as well, use `docker compose --profile lake down -v`.
