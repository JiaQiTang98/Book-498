CREATE OR REPLACE VIEW chapter7.monthly_two_pass AS
WITH top_sites AS
(
    SELECT CounterID
    FROM chapter7.hits_balanced
    WHERE EventDate >= '2013-07-01' AND EventDate < '2013-08-01'
    GROUP BY CounterID
    ORDER BY count() DESC, CounterID
    LIMIT 20
)
SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM chapter7.hits_balanced
WHERE EventDate >= '2013-07-01' AND EventDate < '2013-08-01'
    AND CounterID GLOBAL IN (SELECT CounterID FROM top_sites)
GROUP BY CounterID
ORDER BY hits DESC, CounterID
LIMIT 20;
