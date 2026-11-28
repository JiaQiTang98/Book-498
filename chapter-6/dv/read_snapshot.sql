SELECT id
FROM icebergLocal({table_path:String})
ORDER BY id
FORMAT TSVWithNames;
