CREATE OR REPLACE TABLE chapter7.{relation:Identifier}
(
    EventDate Date32,
    CounterID Int32,
    UserID Int64
)
ENGINE = MergeTree
ORDER BY {sort_key:Identifier}
SETTINGS index_granularity = 8192;
