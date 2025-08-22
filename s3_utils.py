import concurrent.futures
import os
import uuid
from typing import Iterable, List, Optional, Tuple

import boto3
import s3fs
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq


_DEFAULT_REGION = os.getenv("AWS_REGION", "ap-southeast-1")


def _s3_client():
    return boto3.client("s3", region_name=_DEFAULT_REGION)


def _s3_resource():
    return boto3.resource("s3", region_name=_DEFAULT_REGION)


def _s3fs(aws_access_key_id: Optional[str] = None, aws_secret_access_key: Optional[str] = None):
    return s3fs.S3FileSystem(
        anon=False,
        key=aws_access_key_id,
        secret=aws_secret_access_key,
        client_kwargs={"region_name": _DEFAULT_REGION},
        default_cache_type="none",
    )


def list_objects(bucket: str, prefix: str) -> List[str]:
    s3 = _s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    keys: List[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def delete_prefix(bucket: str, prefix: str, max_workers: int = 32) -> int:
    s3 = _s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    total_deleted = 0

    def _delete_batch(batch: List[dict]) -> int:
        if not batch:
            return 0
        resp = s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
        return len(resp.get("Deleted", []))

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures: List[concurrent.futures.Future] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            objs = page.get("Contents", [])
            for i in range(0, len(objs), 1000):
                batch = [{"Key": o["Key"]} for o in objs[i : i + 1000]]
                futures.append(executor.submit(_delete_batch, batch))
        for fut in concurrent.futures.as_completed(futures):
            total_deleted += fut.result()
    return total_deleted


def copy_objects_concurrent(
    source_bucket: str,
    source_prefix: str,
    dest_bucket: str,
    dest_prefix: str,
    max_workers: int = 32,
) -> int:
    s3 = _s3_resource()
    client = _s3_client()
    paginator = client.get_paginator("list_objects_v2")

    def _copy(key: str) -> None:
        src = {"Bucket": source_bucket, "Key": key}
        dest_key = key.replace(source_prefix, dest_prefix, 1)
        s3.Object(dest_bucket, dest_key).copy_from(CopySource=src)

    total = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures: List[concurrent.futures.Future] = []
        for page in paginator.paginate(Bucket=source_bucket, Prefix=source_prefix):
            for obj in page.get("Contents", []):
                futures.append(executor.submit(_copy, obj["Key"]))
                total += 1
        for _ in concurrent.futures.as_completed(futures):
            pass
    return total


def write_parquet_dataset(
    table_name: str,
    df,
    bucket: str,
    base_prefix: str,
    snapshot_date: str,
    run_id: str,
    aws_access_key_id: Optional[str] = None,
    aws_secret_access_key: Optional[str] = None,
    compression: str = "zstd",
    max_rows_per_file: int = 500_000,
    max_partitions: Optional[int] = None,
) -> str:
    """
    Write a pandas DataFrame as a partitioned Parquet dataset with Arrow for speed.

    Returns the dataset S3 prefix written.
    """
    if df is None or getattr(df, "empty", False):
        return ""

    filesystem = _s3fs(aws_access_key_id, aws_secret_access_key)
    dataset_prefix = f"{base_prefix.rstrip('/')}/{table_name}/snapshot_date={snapshot_date}/run_id={run_id}"
    s3_uri = f"s3://{bucket}/{dataset_prefix}"

    if not isinstance(df, pa.Table):
        table = pa.Table.from_pandas(df, preserve_index=False)
    else:
        table = df

    ds.write_dataset(
        data=table,
        base_dir=s3_uri,
        format="parquet",
        filesystem=filesystem,
        existing_data_behavior="overwrite_or_ignore",
        file_options=pq.ParquetWriter,
        max_rows_per_file=max_rows_per_file,
        create_dir=True,
        use_threads=True,
        partitioning_flavor="hive",
    )

    return dataset_prefix