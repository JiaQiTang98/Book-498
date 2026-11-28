#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
run_id="${1:-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
if [[ ! "$run_id" =~ ^[A-Za-z0-9_-]+$ ]]; then
    printf 'Run ID can contain only letters, digits, underscores, and hyphens.\n' >&2
    exit 2
fi
mkdir -p ../results
run_dir="../results/dv-$run_id"
mkdir "$run_dir"
project="book498-ch6-dv-$(date -u +%Y%m%d%H%M%S)-$$-$RANDOM"
compose() { docker compose -p "$project" "$@"; }
client() { compose exec -T clickhouse clickhouse-client "$@"; }
cleanup() {
    compose down --volumes > "$run_dir/cleanup.log" 2>&1 ||
        printf 'See cleanup log for Compose project %s.\n' "$project" >&2
}
trap cleanup EXIT

compose build writer
printf 'Writing two Iceberg v3 snapshots with Spark\n'
if ! compose run --rm --no-deps -T writer > "$run_dir/writer.log" 2>&1; then
    tail -n 35 "$run_dir/writer.log" >&2
    exit 1
fi
parameters=$(python3 verify.py "$run_dir" --client-parameters)
IFS=$'\t' read -r before after table data_file puffin_file <<< "$parameters"

compose up -d clickhouse
for attempt in {1..45}; do
    if client --query 'SELECT version() FORMAT TSV' > "$run_dir/clickhouse-version.txt" 2>/dev/null; then
        break
    fi
    if [[ "$attempt" == 45 ]]; then
        printf 'ClickHouse did not become ready.\n' >&2
        compose logs clickhouse >&2
        exit 1
    fi
    sleep 1
done

client --max_threads=1 --param_data_file="$data_file" \
    --query "SELECT id FROM file({data_file:String}, 'Parquet') FORMAT TSVWithNames" > "$run_dir/parquet.tsv"
client --param_puffin_file="$puffin_file" \
    --query "SELECT referenced_data_file, deleted_rows FROM file({puffin_file:String}, 'Puffin') FORMAT TSVWithNames" \
    > "$run_dir/puffin.tsv"
client --param_table_path="$table" --iceberg_snapshot_id="$before" < read_snapshot.sql > "$run_dir/before.tsv"
client --param_table_path="$table" --iceberg_snapshot_id="$after" < read_snapshot.sql > "$run_dir/after.tsv"
client --param_table_path="$table" < read_snapshot.sql > "$run_dir/latest.tsv"
client --param_table_path="$table" --iceberg_snapshot_id="$before" < read_snapshot.sql > "$run_dir/before-replay.tsv"

python3 verify.py "$run_dir" | tee "$run_dir/checks.txt"
printf 'Results saved to results/dv-%s\n' "$run_id"
