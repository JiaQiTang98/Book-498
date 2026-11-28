import json
import sys
import time
from collections import Counter
from datetime import date
from urllib.error import URLError
from urllib.request import urlopen

import pyarrow as pa
import pyiceberg
from pyarrow import compute as pc
from pyarrow import fs
from pyarrow.parquet import ParquetFile
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import BinaryType, DateType, IntegerType, LongType, NestedField

PUBLIC_ROOT = "clickhouse-public-datasets/hits_compatible/athena_partitioned"
SOURCES = [
    ("2013-07-03", 5, 0),
    ("2013-07-09", 65, 0),
    ("2013-07-15", 0, 0),
    ("2013-07-21", 25, 3),
    ("2013-07-29", 20, 2),
    ("2013-07-31", 70, 0),
]
ROWS_PER_DAY = 50_000
NAMESPACE = "analytics"
IDENTIFIER = f"{NAMESPACE}.hits"
BUCKET = "chapter6"
LOCATION = f"s3://{BUCKET}/{NAMESPACE}/hits"
CATALOG_URL = "http://catalog:8181"
STORAGE_URL = "http://storage:9000"
ACCESS_KEY = "ch6lab"
SECRET_KEY = "ch6-demo-minio-secret"
FIXTURE_REVISION = "ch6-clickbench-six-days-v1"
ARROW_SCHEMA = pa.schema(
    [
        pa.field("EventDate", pa.date32(), nullable=False),
        pa.field("CounterID", pa.int32(), nullable=False),
        pa.field("UserID", pa.int64(), nullable=False),
        pa.field("URL", pa.binary(), nullable=False),
    ]
)


def wait_for_http(url):
    for _ in range(60):
        try:
            with urlopen(url, timeout=2):
                return
        except (URLError, TimeoutError):
            time.sleep(1)
    raise RuntimeError(f"Service did not become ready: {url}")


def sample(public_storage, day, shard, row_group):
    key = f"{PUBLIC_ROOT}/hits_{shard}.parquet"
    with ParquetFile(key, filesystem=public_storage) as parquet:
        batch = next(
            parquet.iter_batches(
                batch_size=ROWS_PER_DAY,
                row_groups=[row_group],
                columns=ARROW_SCHEMA.names,
            )
        )
    values = {
        name: batch.column(batch.schema.get_field_index(name)) for name in ARROW_SCHEMA.names
    }
    values["EventDate"] = pc.cast(pc.cast(values["EventDate"], pa.int32()), pa.date32())
    if len(batch) != ROWS_PER_DAY or set(values["EventDate"].to_pylist()) != {
        date.fromisoformat(day)
    }:
        raise RuntimeError(f"Unexpected row count or date in {key}, row group {row_group}")
    return pa.Table.from_arrays([values[name] for name in ARROW_SCHEMA.names], schema=ARROW_SCHEMA)


def create_table(catalog):
    schema = Schema(
        NestedField(1, "EventDate", DateType(), required=True),
        NestedField(2, "CounterID", IntegerType(), required=True),
        NestedField(3, "UserID", LongType(), required=True),
        NestedField(4, "URL", BinaryType(), required=True),
    )
    return catalog.create_table(
        IDENTIFIER,
        schema=schema,
        location=LOCATION,
        partition_spec=PartitionSpec(
            PartitionField(1, 1000, IdentityTransform(), "event_day")
        ),
        properties={
            "format-version": "2",
            "write.parquet.compression-codec": "zstd",
            "chapter6.fixture_revision": FIXTURE_REVISION,
        },
    )


def populate_fixture(table):
    if table.properties.get("chapter6.fixture_revision") != FIXTURE_REVISION:
        raise RuntimeError(f"Unexpected fixture revision in {IDENTIFIER}")
    completed_batches = len(table.snapshots())
    if completed_batches > 2:
        raise RuntimeError(f"Unexpected snapshot history in {IDENTIFIER}")
    if completed_batches == 2:
        return
    print("Loading six public ClickBench Parquet samples", file=sys.stderr, flush=True)
    public_storage = fs.S3FileSystem(
        anonymous=True, region="eu-central-1", connect_timeout=10, request_timeout=30
    )
    samples = [sample(public_storage, *source) for source in SOURCES]
    half = ROWS_PER_DAY // 2
    for batch_number in range(completed_batches, 2):
        offset = batch_number * half
        table.append(pa.concat_tables([batch.slice(offset, half) for batch in samples]))


def describe_fixture(table):
    files = []
    for record in table.inspect.files().to_pylist():
        if record["content"] != 0:
            raise RuntimeError("The fixture must contain data files only")
        files.append(
            {
                "event_date": record["partition"]["event_day"].isoformat(),
                "rows": record["record_count"],
                "bytes": record["file_size_in_bytes"],
                "path": record["file_path"],
            }
        )
    rows_by_day = Counter()
    files_by_day = Counter()
    for data_file in files:
        rows_by_day[data_file["event_date"]] += data_file["rows"]
        files_by_day[data_file["event_date"]] += 1
    days = {source[0] for source in SOURCES}
    if rows_by_day != {day: ROWS_PER_DAY for day in days} or files_by_day != {
        day: 2 for day in days
    }:
        raise RuntimeError(f"Unexpected file layout: {rows_by_day}, {files_by_day}")
    current = table.current_snapshot()
    return {
        "fixture_revision": FIXTURE_REVISION,
        "pyiceberg_version": pyiceberg.__version__,
        "pyarrow_version": pa.__version__,
        "catalog_table": IDENTIFIER,
        "location": LOCATION,
        "metadata_location": table.metadata_location,
        "snapshot_id": str(current.snapshot_id),
        "snapshot_ids": [str(snapshot.snapshot_id) for snapshot in table.snapshots()],
        "manifest_count": len(current.manifests(table.io)),
        "total_rows": sum(rows_by_day.values()),
        "total_files": len(files),
        "partition_layout": [
            {"event_date": day, "rows": rows_by_day[day], "files": files_by_day[day]}
            for day in sorted(days)
        ],
        "data_files": sorted(files, key=lambda item: (item["event_date"], item["path"])),
        "sources": [
            {
                "event_date": day,
                "parquet": f"s3://{PUBLIC_ROOT}/hits_{shard}.parquet",
                "row_group_zero_based": row_group,
                "first_n_rows": ROWS_PER_DAY,
            }
            for day, shard, row_group in SOURCES
        ],
    }


def main():
    wait_for_http(f"{STORAGE_URL}/minio/health/live")
    storage = fs.S3FileSystem(
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        scheme="http",
        endpoint_override="storage:9000",
        region="us-east-1",
        allow_bucket_creation=True,
    )
    if storage.get_file_info(BUCKET).type == fs.FileType.NotFound:
        storage.create_dir(BUCKET)
    wait_for_http(f"{CATALOG_URL}/v1/config")
    catalog = load_catalog(
        "chapter6",
        **{
            "type": "rest",
            "uri": CATALOG_URL,
            "warehouse": f"s3://{BUCKET}/",
            "s3.endpoint": STORAGE_URL,
            "s3.access-key-id": ACCESS_KEY,
            "s3.secret-access-key": SECRET_KEY,
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
        },
    )
    catalog.create_namespace_if_not_exists(NAMESPACE)
    if catalog.table_exists(IDENTIFIER):
        table = catalog.load_table(IDENTIFIER)
    else:
        table = create_table(catalog)
    populate_fixture(table)
    json.dump(describe_fixture(table), sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
