CREATE TABLE chapter6_examples.{relation:Identifier}
(
    EventDate Date32,
    CounterID Int32,
    UserID Int64,
    URL String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(EventDate)
ORDER BY (EventDate, CounterID, UserID);
