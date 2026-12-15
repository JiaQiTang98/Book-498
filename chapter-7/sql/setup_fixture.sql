CREATE DATABASE IF NOT EXISTS chapter7;
CREATE OR REPLACE TABLE chapter7.fixture
(
    EventDate Date32,
    CounterID Int32,
    UserID Int64,
    bucket UInt8
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO chapter7.fixture
SELECT
    toDate32('2013-07-12') + toInt32(number % 8)
        - if(number >= 3200000, 30, 0) AS EventDate,
    toInt32(if(site_hash % 5 = 0, cityHash64(number, 31) % 20, 20 + site_hash % 10000)) AS CounterID,
    toInt64(cityHash64(number, 42) % 10000000) AS UserID,
    toUInt8(intDiv(number, 8) % 10) AS bucket
FROM
(
    SELECT number, cityHash64(number, 17) AS site_hash
    FROM numbers(6400000)
);
