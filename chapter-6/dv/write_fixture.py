import hashlib
import json
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession


WAREHOUSE = Path("/var/lib/clickhouse/user_files/iceberg-dv/warehouse")
TABLE = "lab.dv.events"


def local_file(uri):
    location = urlsplit(uri)
    if location.scheme not in ("", "file") or location.netloc:
        raise ValueError(f"Expected a local Iceberg file, got {uri}")
    return Path(unquote(location.path))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def write_fixture(spark):
    spark.sql("CREATE NAMESPACE lab.dv")
    spark.sql(f"""
        CREATE TABLE {TABLE} (id INT) USING iceberg
        TBLPROPERTIES (
            'format-version' = '3',
            'write.delete.mode' = 'merge-on-read',
            'write.distribution-mode' = 'none'
        )
    """)
    spark.createDataFrame([(i,) for i in range(101, 107)], "id INT").coalesce(1).sortWithinPartitions(
        "id"
    ).writeTo(TABLE).append()

    def current_snapshot():
        return spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = 'main'").first().snapshot_id

    def current_data_file():
        files = spark.sql(f"SELECT file_path, record_count FROM {TABLE}.files WHERE content = 0").collect()
        require(len(files) == 1 and files[0].record_count == 6, f"Unexpected data files: {files}")
        return files[0].file_path

    before = current_snapshot()
    data_file = current_data_file()
    original_bytes = local_file(data_file).read_bytes()
    spark.sql(f"DELETE FROM {TABLE} WHERE id IN (102, 105)")
    after = current_snapshot()

    snapshot = spark.sql(
        f"SELECT parent_id, operation FROM {TABLE}.snapshots WHERE snapshot_id = {after}"
    ).first()
    require(before != after and snapshot.parent_id == before, "Expected a child snapshot for the delete")
    require(current_data_file() == data_file, "The delete changed the data file path")
    require(local_file(data_file).read_bytes() == original_bytes, "The delete rewrote the original Parquet file")

    deletes = spark.sql(f"SELECT * FROM {TABLE}.files WHERE content <> 0").collect()
    require(len(deletes) == 1, f"Expected one deletion vector, got {deletes}")
    vector = deletes[0].asDict()
    require(vector["content"] == 1 and vector["file_format"] == "PUFFIN"
            and vector["record_count"] == 2 and vector["referenced_data_file"] == data_file
            and vector["content_offset"] >= 0 and vector["content_size_in_bytes"] > 0,
            f"Unexpected Puffin delete manifest entry: {vector}")

    return {
        "spark_version": spark.version,
        "iceberg_format_version": 3,
        "snapshot_before": str(before),
        "snapshot_after": str(after),
        "snapshot_after_parent": str(snapshot.parent_id),
        "snapshot_operation": snapshot.operation,
        "table_path": str(WAREHOUSE / "dv/events"),
        "data_file": data_file,
        "data_file_sha256": hashlib.sha256(original_bytes).hexdigest(),
        "data_file_rows": 6,
        "puffin_file": vector["file_path"],
        "puffin_offset": vector["content_offset"],
        "puffin_blob_bytes": vector["content_size_in_bytes"],
        "puffin_deleted_rows": vector["record_count"],
    }


def main():
    spark = (
        SparkSession.builder.appName("Chapter 6 Iceberg deletion vectors")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lab.type", "hadoop")
        .config("spark.sql.catalog.lab.warehouse", WAREHOUSE.as_uri())
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        fixture = write_fixture(spark)
        print("CH6_DV_FIXTURE=" + json.dumps(fixture), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
