SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM lake.`analytics.hits`
WHERE EventDate = {day:Date}
GROUP BY CounterID
ORDER BY CounterID
FORMAT TSVWithNames;
