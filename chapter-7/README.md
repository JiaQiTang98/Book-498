# Chapter 7 · How to profile a query

[中文版](README.zh.md)

Why can a daily site report read fewer rows from Iceberg yet take longer than MergeTree? Use one Bash or Zsh terminal and Docker with Compose supporting `up --wait`. Start in the directory containing this README. The pinned images are ClickHouse 26.8.6.5 and MinIO. The first start may download images. No external data, catalog, previous chapter or locally installed ClickHouse is needed. No ports are published.

## 1. Small examples, Listings 7.1–7.13

Use [tools.md](tools.md) in one shell. Skip the first `cd chapter-7` if already here. Check the server version. Keep the cluster running for 7.14. To do only the daily report, skip straight to section 2.

**Optional shortcut.** Python 3.8+ and its standard library can run the small queries and checks.

```sh
docker compose up -d --wait
python3 examples.py results/tools
```

See `processes.txt`, `cluster.txt`, `samples.txt` and `stacks.txt` under `results/tools`. The last file contains folded CPU stacks from 300 million rows. For the SVG, run `cp results/tools/stacks.txt cpu-folded.txt` and continue from the `fg_repo=` line of 7.13. Drawing uses curl, Perl and raw.githubusercontent.com. If sampling or downloading is unavailable, use Figure 7.1 and continue.

## 2. Daily report, Listings 7.14–7.25

Run 7.14 once in your shell. Setup starts or reuses the coordinator, starts MinIO and replaces the lab tables in the chapter7 database. Wait for the success message before opening the client.

```sh
sh setup.sh
docker compose exec coordinator clickhouse-client -m -d chapter7
```

The fixture recreates the six dates and report definition from Chapter 6 with deterministic synthetic visits. Only the July 15 file layout changes between the two Iceberg tables. A fresh object prefix is used on each setup. These are local lab credentials. Setup prints the checks below.

| Table | All rows | All files | July 15 files | Rows per file on July 15 |
| --- | ---: | ---: | ---: | ---: |
| lake_small | 300,000 | 35 | 25 | 2,000 |
| lake_compact | 300,000 | 12 | 2 | 25,000 |

In the **same** `coordinator :)` session, copy one numbered SQL block at a time. Do not execute either file as a whole.

| File | Listings | Check |
| --- | --- | --- |
| [steps.sql](sql/steps.sql) | 7.15 then 7.16, once each | First site is 0 with 45 hits and 45 users. Expect same_report = 1. |
| steps.sql | 7.17, five pairs total | Reverse the order in rounds 2 and 4. Zero rows from FORMAT Null is expected. |
| [profile.sql](sql/profile.sql) | 7.18 (A) | Five runs per group. Compare read_rows and median_ms. |
| profile.sql | 7.19–7.21 | Find the primary index, reader output, aggregation input and source processor. |
| profile.sql | 7.22 (B), 7.23 (C), 7.24 (D) | Match B and C by id. D checks the actual number and size of the files. |
| steps.sql | 7.25a once, then 7.25b five times | Check same_report = 1 before timing. |
| profile.sql | Repeat A, B and C | Three groups of five. B and C each show 15 requests. |

[report.sql](sql/report.sql) is a template. [setup.sql](sql/setup.sql) defines the native table and the timed_runs view over system.query_log. [check.sql](sql/check.sql) checks the fixture. Setup handles all three files.

### Interpreting differences

- If the session closes, reconnect with the second command of 7.14. Start at 7.15 to recreate the two temporary tables and restart timing. No reload is needed. A new window excludes earlier runs. Avoid running two timing sessions concurrently.
- Stop on a failed equality check. Check the database and whether the fixture was rebuilt. For missing runs, add only the missing requests. For extra runs, use a fresh session. If B or C is incomplete, repeat A first to flush logs. The displayed IDs are prefixes. C joins full IDs.
- For this fixture expect 50,000 rows delivered by the readers. MergeTree normally scans 57,344 rows across seven granules. Iceberg skips ten files in both layouts and opens 25 or 2. Check D if these differ. GET counts and timings can vary. A faster run is not a correctness check.
- The two Iceberg copies use the same sorted visits. Writing different batch sizes also changes file metadata and may change encoded bytes. This comparison does not measure a fixed cost per GET or reconstruct the original Chapter 6 timings.

### Optional independent check and cleanup

After leaving the client with Ctrl+D, run `python3 verify.py` for a new, independent measurement window. It checks equality, file layout, reads and request IDs without enforcing a timing order. To remove the lab containers, run `docker compose --profile lake down`. To remove this lab’s anonymous data volumes too, use `docker compose --profile lake down -v` instead.
