SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM {db:Identifier}.{relation:Identifier}
WHERE EventDate >= {start:Date32} AND EventDate < {end:Date32}
GROUP BY CounterID
ORDER BY CounterID
FORMAT TSVWithNames;
