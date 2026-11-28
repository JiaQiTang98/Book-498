SELECT CounterID, count() AS hits, uniqExact(UserID) AS unique_users
FROM icebergS3('http://storage:9000/chapter6/analytics/hits/', 'ch6lab', 'ch6-demo-minio-secret')
WHERE EventDate = {day:Date}
GROUP BY CounterID
ORDER BY CounterID
FORMAT TSVWithNames;
