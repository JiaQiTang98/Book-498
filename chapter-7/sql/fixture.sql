INSERT INTO chapter7.fixture
SELECT
    toDate32('2013-07-12') + toInt32(number % 8) AS EventDate,
    toInt32(if(site_hash % 5 = 0, cityHash64(number, 31) % 20, 20 + site_hash % 10000)) AS CounterID,
    toInt64(cityHash64(number, 42) % 10000000) AS UserID,
    toUInt8(intDiv(number, 8) % 10) AS bucket
FROM
(
    SELECT number, cityHash64(number, 17) AS site_hash
    FROM numbers({rows:UInt64})
);
