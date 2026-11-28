SELECT
    query_id,
    if(mapContains(Settings, 'use_iceberg_partition_pruning'),
       Settings['use_iceberg_partition_pruning'],
       (SELECT default FROM system.settings WHERE name = 'use_iceberg_partition_pruning')) AS partition_pruning_setting,
    mapContains(Settings, 'use_iceberg_partition_pruning') AS partition_pruning_logged,
    if(mapContains(Settings, 'use_query_condition_cache'),
       Settings['use_query_condition_cache'],
       (SELECT default FROM system.settings WHERE name = 'use_query_condition_cache')) AS query_condition_cache_setting,
    Settings['iceberg_snapshot_id'] AS snapshot_setting,
    normalized_query_hash,
    query_duration_ms,
    read_rows,
    read_bytes,
    memory_usage,
    ProfileEvents['IcebergPartitionPrunedFiles'] AS iceberg_partition_pruned_files,
    ProfileEvents['IcebergMinMaxIndexPrunedFiles'] AS iceberg_minmax_pruned_files,
    ProfileEvents['IcebergMetadataReturnedObjectInfos'] AS iceberg_candidate_objects,
    ProfileEvents['ObjectStorageReadObjects'] AS object_storage_opened_objects,
    ProfileEvents['QueryConditionCacheHits'] AS query_condition_cache_hits,
    ProfileEvents['ParquetMetadataCacheHits'] AS parquet_metadata_cache_hits,
    ProfileEvents['S3GetObject'] AS s3_get_object_calls,
    ProfileEvents['ReadBufferFromS3Bytes'] AS s3_read_bytes
FROM system.query_log
WHERE type = 'QueryFinish'
    AND is_initial_query = 1
    AND startsWith(query_id, {query_prefix:String})
ORDER BY query_id
FORMAT TSVWithNames;
