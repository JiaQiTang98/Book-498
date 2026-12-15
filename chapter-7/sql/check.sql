-- Run before opening the interactive client. Never count these as timing queries.
SELECT throwIf(count() != 300000 OR countIf(EventDate = '2013-07-15') != 50000,
               'Unexpected MergeTree row count') AS mt_check
FROM native_hits FORMAT Null;
SELECT throwIf(count() != 300000 OR countIf(EventDate = '2013-07-15') != 50000
               OR uniqExact(_path) != 35 OR uniqExactIf(_path, EventDate = '2013-07-15') != 25,
               'Expected 35 files in lake_small and 25 for July 15') AS small_check
FROM lake_small FORMAT Null;
SELECT throwIf(count() != 300000 OR countIf(EventDate = '2013-07-15') != 50000
               OR uniqExact(_path) != 12 OR uniqExactIf(_path, EventDate = '2013-07-15') != 2,
               'Expected 12 files in lake_compact and 2 for July 15') AS compact_check
FROM lake_compact FORMAT Null;
SELECT 'lake_small' AS layout, count() AS rows, uniqExact(_path) AS files,
    uniqExactIf(_path, EventDate = '2013-07-15') AS day_files FROM lake_small
UNION ALL
SELECT 'lake_compact', count(), uniqExact(_path), uniqExactIf(_path, EventDate = '2013-07-15') FROM lake_compact
FORMAT TSVWithNames;
