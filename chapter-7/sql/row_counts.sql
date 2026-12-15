-- Optional after 7.13. Paste in the same client. Read the last three rows.
-- 7.13 后选做。在原客户端整段粘贴，比较最后三行。重复执行只显示各自最近一次。
SELECT * FROM day_small SETTINGS log_comment = 'proof-report' FORMAT Null;

EXPLAIN ANALYZE indexes = 0, description = 0
SELECT * FROM day_small SETTINGS log_comment = 'proof-short';

EXPLAIN ANALYZE indexes = 1, description = 1, header = 1
SELECT * FROM day_small SETTINGS log_comment = 'proof-long';

SYSTEM FLUSH LOGS;
SELECT tag, read_rows, result_rows, selected_rows, opened
FROM
(
    SELECT log_comment AS tag, read_rows, result_rows,
           ProfileEvents['SelectedRows'] AS selected_rows,
           ProfileEvents['ObjectStorageReadObjects'] AS opened
    FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query = 1
      AND log_comment IN ('proof-report', 'proof-short', 'proof-long')
      AND query_start_time_microseconds >= (SELECT since FROM lab_start)
    ORDER BY query_start_time_microseconds DESC
    LIMIT 1 BY log_comment
)
ORDER BY indexOf(['proof-report', 'proof-short', 'proof-long'], tag);
