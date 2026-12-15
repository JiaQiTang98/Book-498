CREATE OR REPLACE TABLE raw_ch6_runs
(
    query_id String,
    ms UInt64,
    read_rows UInt64,
    result_rows UInt64,
    analysis_us UInt64,
    build_us UInt64,
    meta_us UInt64,
    iter_us UInt64,
    s3_us UInt64,
    opened UInt64,
    gets UInt64,
    heads UInt64,
    s3_B UInt64,
    json_n UInt64,
    list_n UInt64,
    manifest_n UInt64,
    parquet_n UInt64,
    meta_B UInt64,
    parquet_B UInt64,
    catalog_span_us Nullable(UInt64),
    to_parquet_us Nullable(UInt64),
    readers_us UInt64,
    readers_rows UInt64,
    agg_us UInt64
) ENGINE = Memory;

CREATE OR REPLACE TABLE raw_ch6_timeline
(
    from_start_us UInt64,
    logger_name String,
    stage String,
    object_size_B Nullable(UInt64)
) ENGINE = Memory;

CREATE OR REPLACE TABLE raw_ch6_cache
(
    tag String,
    ms UInt64,
    read_rows UInt64,
    result_rows UInt64,
    opened UInt64,
    gets UInt64,
    heads UInt64,
    s3_B UInt64,
    analysis_us UInt64,
    meta_wait_us UInt64,
    meta_hits UInt64
) ENGINE = Memory;

CREATE OR REPLACE VIEW history AS
SELECT *, if(endsWith(query_id, '-iceberg'), 'Iceberg', 'MergeTree') AS engine,
       toUInt8(splitByChar('-', query_id)[-2]) AS round_no
FROM raw_ch6_runs;
CREATE OR REPLACE VIEW cache_test AS
SELECT *, toUInt8(splitByChar('-', tag)[-2]) AS round_no,
       toUInt8(right(tag, 1)) AS cache_on
FROM raw_ch6_cache;
