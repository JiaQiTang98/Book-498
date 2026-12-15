# Chapter 7  Profiling a daily site report

[中文](README.zh.md)

Follow the site report from Chapter 6 through the query logs, execution plans, and a six-round file layout experiment. The saved logs are included. The listing numbers match Chapter 7.

## 7.1 Prepare the lab

Open Bash or Zsh in the `chapter-7` directory of this repository or the extracted lab. Use Docker and Docker Compose with `up --wait` support. The first image pull needs a network connection. The project uses pinned ClickHouse 26.8.6.5 and MinIO images and publishes no host ports. It defaults to `book498-chapter7-case`. Use a dedicated lab and run one copy at a time.

```sh
sh setup.sh
```

This recreates the lab tables and views, generates 300,000 visits and imports the Chapter 6 logs. Wait for `Chapter 7 ready` before starting the client.

```sh
docker compose exec coordinator clickhouse-client -d chapter7
```

## 7.2–7.17 Follow the report

Paste the numbered blocks from [sql/case.sql](sql/case.sql) into a single ClickHouse client in order. Keep the connection open for the temporary tables.

| Listings | What to look for |
| --- | --- |
| 7.2 | Five stored runs per table, with medians of 2 ms and 19 ms. |
| 7.3–7.5 | Observe your own sleep query. Compare aggregation work in the saved reports. The gap is 0.015 ms. |
| 7.6–7.8 | Compare analysis time, first-run events and the separate cache test. Round zero is the warm-up. |
| 7.9 | Both `small_ok` and `compact_ok` should be 1 after checking all 1,000 sites in the new dataset. |
| 7.10–7.13 | Predict the scan from seven granules. Check aggregation inputs in both plans. |
| 7.14 | The same 50,000 rows occupy 25 small files or two larger ones. |
| 7.15 | Run all 18 statements once. The book shows the first round only. `FORMAT Null` suppresses report output. |
| 7.16–7.17 | Expect six runs in each group and 18 requests in total. Compare rows and files before comparing time. |

After 7.13, optionally paste [sql/row_counts.sql](sql/row_counts.sql). Compare the final three lines for the plain report and two plan lengths. The test has separate tags. The file `sql/report.sql` is a template. The setup script fills in the table name.

If disconnected, use the second command in 7.1 again. Resume at 7.3 for the sleep probe or 7.9 for the file experiment. You can repeat 7.16 and 7.17. After a server restart, rerun `sh setup.sh` to reload the in-memory history.

## Read the evidence

- [Five rounds](evidence/ch6-runs.tsv), [the first Iceberg timeline](evidence/ch6-timeline.tsv) and [the fixed-snapshot cache test](evidence/ch6-cache.tsv) are historical records. The lab recomputes statistics without connecting to the Chapter 6 catalog.
- [Sleep processors](evidence/ch7-probe.tsv), [plans](evidence/ch7-plans.txt), [six rounds](evidence/ch7-layouts.tsv) and [18 requests](evidence/ch7-requests.tsv) show one run of the new experiment. Both Iceberg tables access MinIO directly with warm metadata. The 16 ms and 7 ms medians are illustrative. Compare the measurements from your own run.
- [Plan counts](evidence/ch7-counts.tsv) and [progress updates](evidence/ch7-trace.tsv) document a separate check. The trace groups updates by inner and outer pipeline. `S` is the report, `ES` the short plan and `ESplus` the longer plan. The memory and thread samples come from a single separate distinct-count run.

## 7.18–7.25 Additional cases and checks

Press Ctrl+D to exit the client. Run 7.18 in [tools.md](tools.md), then choose 7.19, 7.20–7.21, 7.22–7.23 or 7.24–7.25 in the same shell. Repeat 7.18 for new IDs when rerunning a case. Drawing the flame graph needs curl, Perl and a network connection. Listing 7.25 downloads and runs a pinned FlameGraph script.

Optional checks use Python 3.8+ with its standard library. Run `python3 verify.py` for a new session covering 7.2–7.17 and the plan counts. Avoid concurrent timing runs. After starting workers with 7.18, use `python3 examples.py results/tools` to test the other tools and additional examples. Choose an unused output directory.

Stop the lab when finished.

```sh
docker compose --profile lake down
```
