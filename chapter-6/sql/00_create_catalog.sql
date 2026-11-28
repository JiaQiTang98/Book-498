SET allow_database_iceberg = 1;

CREATE DATABASE IF NOT EXISTS lake
ENGINE = DataLakeCatalog('http://catalog:8181/v1', 'ch6lab', 'ch6-demo-minio-secret')
SETTINGS
    catalog_type = 'rest',
    warehouse = 's3://chapter6/',
    storage_endpoint = 'http://storage:9000/chapter6';
