SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM chapter7.{source:Identifier}
WHERE EventDate >= '2013-07-01' AND EventDate < '2013-08-01'
GROUP BY CounterID
ORDER BY hits DESC, CounterID
LIMIT 20;
