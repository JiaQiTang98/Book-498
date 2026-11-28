INSERT INTO chapter6_examples.{relation:Identifier}
SELECT EventDate, CounterID, UserID, URL
FROM lake.`analytics.hits`;
