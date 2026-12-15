#!/bin/sh
set -eu
cd "$(dirname "$0")"

docker compose up -d --wait coordinator shard1 shard2

client() {
    node=$1
    shift
    docker compose exec -T "$node" clickhouse-client "$@"
}

client coordinator --multiquery < sql/setup_fixture.sql

for node in shard1 shard2; do
    client "$node" --query 'CREATE DATABASE IF NOT EXISTS chapter7'
done

for layout in skewed balanced; do
    case "$layout" in
        skewed) boundary=9 ;;
        balanced) boundary=5 ;;
    esac
    relation=hits_${layout}_local

    for node in shard1 shard2; do
        client "$node" --param_relation="$relation" --param_sort_key=EventDate < sql/create_local.sql
        case "$node" in
            shard1) lower=0; upper=$boundary ;;
            shard2) lower=$boundary; upper=10 ;;
        esac
        client "$node" --param_relation="$relation" --param_lo="$lower" --param_hi="$upper" --query "
            INSERT INTO chapter7.{relation:Identifier}
            SELECT EventDate, CounterID, UserID
            FROM remote('coordinator', chapter7.fixture)
            WHERE bucket >= {lo:UInt8} AND bucket < {hi:UInt8}
        "
    done

    client coordinator --param_relation="hits_$layout" --param_remote="$relation" --query "
        CREATE OR REPLACE TABLE chapter7.{relation:Identifier}
        (EventDate Date32, CounterID Int32, UserID Int64)
        ENGINE = Distributed('chapter7_workers', 'chapter7', {remote:String})
    "
done

create_report() {
    node=$1
    view=$2
    relation=$3
    {
        printf 'CREATE OR REPLACE VIEW chapter7.%s AS\n' "$view"
        sed "s/{source:Identifier}/$relation/" sql/report.sql
    } | client "$node"
}

create_report coordinator monthly_90_10 hits_skewed
create_report coordinator monthly_50_50 hits_balanced
create_report shard1 monthly_shard1 hits_balanced_local

client coordinator < sql/two_pass.sql
