SELECT
    CounterID,
    count() AS hits,
    uniqExact(UserID) AS unique_users,
    sum(length(URL)) AS url_bytes
FROM lake.`analytics.hits`
WHERE EventDate >= {start:Date32} AND EventDate < {end:Date32}
GROUP BY CounterID
ORDER BY CounterID
FORMAT TSVWithNames;
