SELECT referenced_data_file, deleted_rows
FROM url({sample_url:String}, 'Puffin')
FORMAT TSVWithNames;
