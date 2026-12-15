# Chapter 7 — How to Profile Your Query

## The slow monthly Top 20 report

Use Docker with Compose. From the `chapter-7` directory, run:

```sh
sh setup.sh
docker compose exec coordinator clickhouse-client -m -d chapter7
```

Setup starts ClickHouse 26.8.6.5 on a private network. It creates the same June and July visits in two layouts and installs the report views. Follow the chapter in the live client. Keep the coordinator session open because it holds the temporary start time and the reference report. Run the shard plans in a second terminal:

```sh
docker compose exec shard1 clickhouse-client -m -d chapter7
```

- `sql/report.sql` shows the common query behind `monthly_90_10`, `monthly_50_50`, and `monthly_shard1`.
- `sql/profile.sql` contains the labeled diagnostic SQL blocks. Run each block when the chapter calls for it. The queries read the system logs live.
- `sql/two_pass.sql` defines a rewrite on the same 50/50 layout. It finds the Top 20 by hits first, then computes exact unique visitors for those sites.

This case uses generated data so the two layouts exercise different aggregation paths reproducibly. Use `docker compose down` when finished.

## Small profiling examples

Follow the chapter’s client listings, or use Docker Compose and Python 3 to run the separate examples:

```sh
docker compose up -d --wait
python3 examples.py results/tools
```
