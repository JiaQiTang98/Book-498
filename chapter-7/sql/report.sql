SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM chapter7.{source:Identifier}
WHERE EventDate = '2013-07-15'
GROUP BY CounterID
ORDER BY CounterID;
