SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM chapter7.{relation:Identifier}
WHERE EventDate >= {start:Date32} AND EventDate < {end:Date32}
GROUP BY CounterID
ORDER BY hits DESC, CounterID
LIMIT 20
