#!/bin/sh
set -eu
cd "$(dirname "$0")"
docker compose up -d --wait coordinator storage
ch7_client() { docker compose exec -T coordinator clickhouse-client "$@"; }
# A fresh object prefix prevents a second setup from appending to earlier snapshots.
prefix=$(ch7_client --query 'SELECT generateUUIDv4()')
attempt=0
until docker compose exec -T storage curl -fsS http://localhost:9000/minio/health/ready >/dev/null 2>&1; do
    attempt=$((attempt+1))
    if [ "$attempt" -ge 30 ]; then
        echo 'MinIO is not ready. Check docker compose logs storage.' >&2
        exit 1
    fi
    sleep 1
done
printf '%s\n' 'Creating 300,000 visits. Writing Iceberg files to local MinIO ...'
{
    cat sql/setup.sql
    for layout in small compact; do
        printf "CREATE OR REPLACE TABLE lake_%s (EventDate Date32, CounterID Int32, UserID Int64)\n" "$layout"
        printf "ENGINE = IcebergS3('http://storage:9000/chapter7/%s/%s/', 'ch7lab', 'ch7-local-demo') PARTITION BY EventDate;\n" "$prefix" "$layout"
        for day in 03 09 15 21 29 31; do
            batch=25000
            if [ "$layout" = small ] && [ "$day" = 15 ]; then batch=2000; fi
            offset=0
            while [ "$offset" -lt 50000 ]; do
                printf "INSERT INTO lake_%s SELECT * FROM native_hits WHERE EventDate = '2013-07-%s' ORDER BY CounterID, UserID LIMIT %s, %s;\n" "$layout" "$day" "$offset" "$batch"
                offset=$((offset + batch))
            done
        done
    done
    for pair in mt:native_hits small:lake_small compact:lake_compact; do
        printf 'CREATE OR REPLACE VIEW day_%s AS\n' "${pair%%:*}"
        sed "s/{source:Identifier}/${pair#*:}/" sql/report.sql
    done
} | ch7_client --multiquery
ch7_client -d chapter7 --multiquery < sql/check.sql
ch7_client -d chapter7 --multiquery < sql/history.sql
for pair in runs:ch6_runs timeline:ch6_timeline cache:ch6_cache; do
    tail -n +2 "evidence/ch6-${pair%:*}.tsv" | ch7_client -d chapter7 \
        --query "INSERT INTO raw_${pair#*:} FORMAT TSV"
done
ch7_client -d chapter7 --query "SELECT throwIf(
    (SELECT count() FROM history) != 10 OR
    (SELECT count() FROM raw_ch6_timeline) != 14 OR
    (SELECT count() FROM raw_ch6_cache) != 14, 'Incomplete Chapter 6 evidence') FORMAT Null"
printf '%s\n' 'Chapter 7 ready. Open the client and start at 7.2.'
