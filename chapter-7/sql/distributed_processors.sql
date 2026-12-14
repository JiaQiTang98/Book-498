SELECT hostName() AS host, initial_query_id, query_id, name,
       count() AS processors, sum(elapsed_us) AS work_us,
       sum(input_wait_elapsed_us) AS input_wait_us,
       sum(output_wait_elapsed_us) AS output_wait_us,
       sum(input_rows) AS input_rows, sum(output_rows) AS output_rows
FROM clusterAllReplicas('chapter7_logs', system.processors_profile_log)
WHERE event_date >= yesterday() AND startsWith(initial_query_id, {prefix:String})
GROUP BY host, initial_query_id, query_id, name
ORDER BY initial_query_id, host, work_us DESC, name
FORMAT TSVWithNames
