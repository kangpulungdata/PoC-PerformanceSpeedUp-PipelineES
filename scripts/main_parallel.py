import os
import sys
import json
from datetime import datetime

import boto3

from .writer_buffer import BufferedParquetS3Writer
from .services_parallel import execute_task_parallel


def get_ec2_secret():
    import secrets  # project local module
    return json.loads(secrets.get_secret())


def main() -> None:
    dt = datetime.utcnow().strftime("%Y%m%d")

    # Config (keep host/index consistent with your current job)
    host_elastic = os.environ.get("ES_HOST", "elasticsearch.rupadata.link")
    index = os.environ.get("ES_INDEX", "productsvariant_data")
    slices = int(os.environ.get("ES_SLICES", "8"))
    size = int(os.environ.get("ES_PAGE_SIZE", "2000"))
    s3_region = os.environ.get("AWS_REGION", "ap-southeast-1")

    # Writer to curated_stage with dt partition
    bucket = "datalake-internal-ruparupa"
    base_prefix = "structured/elasticsearch/curated_stage"

    writer = BufferedParquetS3Writer(
        bucket=bucket,
        base_prefix=base_prefix,
        dt=dt,
        compression="zstd",
        target_file_size_bytes=256 * 1024 * 1024,
        min_rows_per_file=50_000,
        s3_region=s3_region,
    )

    total_batches = 0
    try:
        total_batches = execute_task_parallel(
            host=host_elastic,
            index=index,
            doc_type="product",
            size=size,
            slices=slices,
            timeout=1000,
            writer=writer,
        )
    finally:
        writer.close()

    print(f"Finished sliced scroll. Batches: {total_batches}")

    # Optionally trigger a Lambda to stop snapshot as in original script
    if total_batches >= 300:
        try:
            lambda_client = boto3.client("lambda", region_name=s3_region)
            event = {"actionInstance": False}
            lambda_client.invoke(
                FunctionName="elasticsearchSnapshotTrigger",
                InvocationType="Event",
                Payload=json.dumps(event),
            )
        except Exception as e:
            print(f"Lambda trigger failed: {e}")


if __name__ == "__main__":
    main()

