SELECT
    hostName() AS host,
    is_initial_query,
    query_id,
    initial_query_id,
    query_duration_ms,
    read_rows,
    read_bytes,
    memory_usage,
    result_rows,
    ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us,
    ProfileEvents['NetworkReceiveBytes'] AS network_receive_bytes,
    ProfileEvents['NetworkSendBytes'] AS network_send_bytes,
    ProfileEvents['AggregationConvertedToTwoLevel'] AS converted_to_two_level,
    ProfileEvents['AggregationHashTablesInitializedAsTwoLevel'] AS initialized_as_two_level
FROM clusterAllReplicas('chapter7_logs', system.query_log)
WHERE event_date >= yesterday() AND type = 'QueryFinish'
    AND startsWith(initial_query_id, {prefix:String})
ORDER BY initial_query_id, is_initial_query DESC, host, query_id
FORMAT TSVWithNames
