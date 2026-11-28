SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM lake.`analytics.hits`
GROUP BY CounterID
ORDER BY CounterID
FORMAT TSVWithNames;
