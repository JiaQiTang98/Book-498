#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

run_id="${1:-$(date -u +%Y%m%dT%H%M%SZ)}"
if [[ ! "$run_id" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    printf 'Run ID can contain only letters, digits, underscores, and hyphens.\n' >&2
    exit 2
fi
results_root="${CH6_RESULTS_DIR:-results}"
mkdir -p "$results_root"
run_dir="$results_root/$run_id"
mkdir "$run_dir"
day="2013-07-15"
query_prefix="ch6-$run_id-pruning-"

compose() {
    docker compose "$@"
}

client() {
    compose exec -T clickhouse clickhouse-client "$@"
}

wait_for_clickhouse() {
    for attempt in {1..45}; do
        if client --query "SELECT 1" > /dev/null 2>&1; then
            return
        fi
        sleep 1
    done
    printf 'ClickHouse did not become ready. Check the clickhouse service logs.\n' >&2
    return 1
}

compose up -d storage catalog clickhouse
wait_for_clickhouse
compose build writer
compose run --rm --no-deps -T writer > "$run_dir/fixture.json"
snapshot_id=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["snapshot_id"])' "$run_dir/fixture.json")
printf 'Iceberg snapshot %s, target day %s\n' "$snapshot_id" "$day"

{
    printf 'run_id=%s\n' "$run_id"
    printf 'collected_at_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf 'host_arch=%s\n' "$(uname -m)"
    docker version --format 'Docker client {{.Client.Version}} / server {{.Server.Version}}'
    docker compose version
    compose images
} > "$run_dir/environment.txt"
client --query "SELECT version() AS clickhouse_version, timezone() AS server_timezone FORMAT TSVWithNames" > "$run_dir/clickhouse.tsv"
client --query "
    SELECT name, value FROM system.build_options
    WHERE name IN ('VERSION_DESCRIBE', 'VERSION_GITHASH')
    ORDER BY name FORMAT TSVWithNames" > "$run_dir/build.tsv"

client --multiquery < sql/00_create_catalog.sql
client --multiquery < sql/01_verify_catalog.sql > "$run_dir/catalog-inspection.txt"
client --iceberg_snapshot_id="$snapshot_id" --param_day="$day" < sql/02_path_query.sql > "$run_dir/path.tsv"
client --iceberg_snapshot_id="$snapshot_id" --param_day="$day" < sql/03_catalog_query.sql > "$run_dir/catalog.tsv"
diff -u "$run_dir/path.tsv" "$run_dir/catalog.tsv"

common_settings=(
    --iceberg_snapshot_id="$snapshot_id"
    --log_queries=1
    --log_query_settings=1
    --max_threads=2
    --use_query_cache=0
    --enable_filesystem_cache=0
    --use_iceberg_metadata_files_cache=0
    --input_format_parquet_filter_push_down=0
    --input_format_parquet_bloom_filter_push_down=0
    --input_format_parquet_dictionary_filter_push_down=0
    --input_format_parquet_page_filter_push_down=0
)

client "${common_settings[@]}" --use_query_condition_cache=0 --query "
    SELECT name, value, default
    FROM system.settings
    WHERE name IN (
        'iceberg_snapshot_id', 'log_queries', 'log_query_settings', 'max_threads', 'use_query_cache',
        'enable_filesystem_cache', 'use_iceberg_metadata_files_cache', 'input_format_parquet_filter_push_down',
        'input_format_parquet_bloom_filter_push_down', 'input_format_parquet_dictionary_filter_push_down',
        'input_format_parquet_page_filter_push_down',
        'use_iceberg_partition_pruning', 'use_query_condition_cache'
    )
    ORDER BY name
    FORMAT TSVWithNames" > "$run_dir/fixed-settings.tsv"

run_pruning() {
    local mode="$1" setting="$2" phase="$3" condition_cache="$4"
    client "${common_settings[@]}" --use_iceberg_partition_pruning="$setting" \
        --use_query_condition_cache="$condition_cache" \
        --query_id="${phase}-${mode}" --param_day="$day" < sql/03_catalog_query.sql
}

run_pruning off 0 "ch6-$run_id-warmup" 0 > /dev/null
run_pruning on 1 "ch6-$run_id-warmup" 0 > /dev/null
for round in 01 02 03; do
    printf 'Partition-pruning comparison %s/03\n' "$round"
    if [[ "$round" == "02" ]]; then
        run_pruning on 1 "$query_prefix$round" 0 > "$run_dir/on-$round.tsv"
        run_pruning off 0 "$query_prefix$round" 0 > "$run_dir/off-$round.tsv"
    else
        run_pruning off 0 "$query_prefix$round" 0 > "$run_dir/off-$round.tsv"
        run_pruning on 1 "$query_prefix$round" 0 > "$run_dir/on-$round.tsv"
    fi
done

client "${common_settings[@]}" --use_iceberg_partition_pruning=1 --use_query_condition_cache=0 \
    --query_id="${query_prefix}control" < sql/05_no_date_control.sql > "$run_dir/control.tsv"
run_pruning off 0 "ch6-$run_id-condition-cache-warmup" 1 > /dev/null
run_pruning off 0 "${query_prefix}cache" 1 > "$run_dir/cache-off.tsv"
run_pruning on 1 "${query_prefix}cache" 1 > "$run_dir/cache-on.tsv"

client --query "SYSTEM FLUSH LOGS"
client --param_query_prefix="$query_prefix" < sql/04_query_log.sql > "$run_dir/query-log.tsv"
python3 verify_results.py "$run_dir" "$day" "$query_prefix" | tee "$run_dir/checks.txt"
printf 'Results saved to %s\n' "$run_dir"
