SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM lake.`analytics.hits`
WHERE CounterID = 17
GROUP BY CounterID
ORDER BY CounterID
FORMAT TSVWithNames;
