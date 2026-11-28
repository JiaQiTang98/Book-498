SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM
(
    SELECT CounterID, UserID
    FROM lake.`analytics.hits`
    WHERE EventDate >= {start:Date32} AND EventDate < {cutoff:Date32}

    UNION ALL

    SELECT CounterID, UserID
    FROM chapter6_examples.{relation:Identifier}
    WHERE EventDate >= {cutoff:Date32} AND EventDate < {end:Date32}
)
GROUP BY CounterID
ORDER BY CounterID
FORMAT TSVWithNames;
