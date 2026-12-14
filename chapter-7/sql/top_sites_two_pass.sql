WITH top_sites AS
(
    SELECT CounterID
    FROM chapter7.{relation:Identifier}
    WHERE EventDate >= {start:Date32} AND EventDate < {end:Date32}
    GROUP BY CounterID
    ORDER BY count() DESC, CounterID
    LIMIT 20
)
SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM chapter7.{relation:Identifier}
WHERE EventDate >= {start:Date32} AND EventDate < {end:Date32}
    AND CounterID IN (SELECT CounterID FROM top_sites)
GROUP BY CounterID
ORDER BY hits DESC, CounterID
LIMIT 20
