from __future__ import annotations

import os
import sys
from datetime import datetime
from typing import Dict, Any

import boto3

from config import CONFIG
from timer_utils import StepTimer
from s3_utils_testing import delete_prefix, copy_prefix, size_and_count
import athena_utils


GLOBAL_TIMER: StepTimer | None = None


def _install_secrets_stub_if_needed():
    """Install a lightweight stub for the local `secrets` module before importing
    `services`. This prevents Secrets Manager calls during testing.

    The stub returns a JSON string compatible with `json.loads(secrets.get_secret())`
    used in `services.py`.
    """
    if "services" in sys.modules:
        # Too late to stub; services already imported.
        return False
    if os.getenv("USE_SECRETS_STUB", "1") != "1":
        return False

    import types
    import json as _json

    def _get_secret():
        payload = {
            # Keep keys referenced in codepath, others are left blank
            "ACCESS_KEY": os.getenv("AWS_ACCESS_KEY_ID", ""),
            "SECRET_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
            "user_db": "",
            "pass_db": "",
            "host_elastic": "",
            "index_elastic_product": "",
        }
        return _json.dumps(payload)

    stub = types.SimpleNamespace(get_secret=_get_secret)
    sys.modules["secrets"] = stub
    return True


def _monkey_patch_upload_to_aws():
    """Override services.upload_to_aws to write into testing S3 bucket/prefix.

    This impacts calls performed via `inserting.py` which references
    `import services as sc` then calls `sc.upload_to_aws(...)`.
    """
    import services  # imported here so we can replace the attribute
    import pandas as pd

    def upload_to_aws_testing(data: "pd.DataFrame", table: str, partition: int):
        from botocore.exceptions import ClientError
        import logging

        logger = logging.getLogger("upload_to_aws_testing")

        if data is None or getattr(data, "empty", True):
            print(f"[upload_to_aws_testing] Skip empty DataFrame for table={table}")
            return

        uri = f"s3://{CONFIG.test_bucket}/{CONFIG.temp_prefix}{table}/{table} partition {partition}.parquet"
        print(f"[upload_to_aws_testing] Writing {len(data)} rows to {uri}")
        try:
            # Convert all columns to string for schema stability like original code
            timer = GLOBAL_TIMER
            if timer is None:
                data.astype(str).to_parquet(uri, index=False, engine="pyarrow")
            else:
                with timer.measure(f"s3.write_temp.{table}"):
                    data.astype(str).to_parquet(uri, index=False, engine="pyarrow")
        except Exception as exc:  # noqa: BLE001 - surface content
            raise RuntimeError(f"Failed uploading parquet to {uri}: {exc}")

    # Swap the implementation
    services.upload_to_aws = upload_to_aws_testing  # type: ignore[attr-defined]


def _monkey_patch_mapping_timer():
    import mapping as mappingModule

    original = mappingModule.get_all_data

    def wrapped(hit):
        timer = GLOBAL_TIMER
        if timer is None:
            return original(hit)
        with timer.measure("mapping.get_all_data"):
            return original(hit)

    mappingModule.get_all_data = wrapped  # type: ignore[assignment]


def _monkey_patch_es_client_timer():
    import services as servicesModule
    OriginalES = servicesModule.Elasticsearch

    class TimedElasticsearch:
        def __init__(self, *args, **kwargs):
            self._inner = OriginalES(*args, **kwargs)

        def search(self, *args, **kwargs):
            timer = GLOBAL_TIMER
            if timer is None:
                return self._inner.search(*args, **kwargs)
            with timer.measure("es.search"):
                return self._inner.search(*args, **kwargs)

        def scroll(self, *args, **kwargs):
            timer = GLOBAL_TIMER
            if timer is None:
                return self._inner.scroll(*args, **kwargs)
            with timer.measure("es.scroll"):
                return self._inner.scroll(*args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    servicesModule.Elasticsearch = TimedElasticsearch  # type: ignore[assignment]


def _ensure_athena_tables(timer: StepTimer):
    if not CONFIG.glue_role_arn:
        print("[athena] GLUE_ROLE_ARN not set. Skipping crawler & table creation.")
        return

    glue = boto3.client("glue", region_name=CONFIG.aws_region)

    with timer.measure("athena.ensure_database"):
        created = athena_utils.ensure_glue_database(glue, CONFIG.athena_database)
        if created:
            print(f"[athena] Created Glue database {CONFIG.athena_database}")
        else:
            print(f"[athena] Using existing Glue database {CONFIG.athena_database}")

    crawler_name = f"es-testing-{CONFIG.athena_database.replace('_', '-')}"
    s3_target = f"s3://{CONFIG.test_bucket}/{CONFIG.curated_prefix}"

    with timer.measure("athena.ensure_crawler"):
        created = athena_utils.ensure_crawler(
            glue,
            crawler_name,
            CONFIG.glue_role_arn,
            CONFIG.athena_database,
            s3_target,
        )
        print(f"[athena] {'Created' if created else 'Updated'} crawler {crawler_name}")

    with timer.measure("athena.crawl"):
        info = athena_utils.run_crawler_and_wait(glue, crawler_name)
        print(f"[athena] Crawler finished. Last crawl: {info.get('LastCrawl')}")


def main() -> int:
    timer = StepTimer()
    global GLOBAL_TIMER
    GLOBAL_TIMER = timer

    # 0) Clean test prefixes
    with timer.measure("s3.clean.temp"):
        delete_prefix(CONFIG.test_bucket, CONFIG.temp_prefix)
    with timer.measure("s3.clean.curated"):
        delete_prefix(CONFIG.test_bucket, CONFIG.curated_prefix)

    # 1) Monkey-patch upload_to_aws to redirect temp writes
    _install_secrets_stub_if_needed()
    _monkey_patch_upload_to_aws()
    _monkey_patch_mapping_timer()

    # 2) Run the existing ES -> S3 temp_folder step via services.execute_task
    import services as servicesClient
    _monkey_patch_es_client_timer()

    print(datetime.now())
    total_chunk = 0
    with timer.measure("es.scroll_and_write_temp"):
        total_chunk = servicesClient.execute_task()
    print(f"Finished flattening, total scroll pages: {total_chunk}")
    print(datetime.now())

    # 3) Copy temp_folder to curated inside testing bucket
    from s3_utils_testing import copy_prefix

    with timer.measure("s3.copy.temp_to_curated"):
        copy_prefix(
            CONFIG.test_bucket,
            CONFIG.temp_prefix,
            CONFIG.test_bucket,
            CONFIG.curated_prefix,
        )

    # 4) Optionally create/refresh Athena tables pointing to curated
    _ensure_athena_tables(timer)

    # 5) Summaries and metrics
    temp_files, temp_bytes = size_and_count(CONFIG.test_bucket, CONFIG.temp_prefix)
    curated_files, curated_bytes = size_and_count(CONFIG.test_bucket, CONFIG.curated_prefix)

    print("\n=== ES → S3 Testing Trace (ruparupa-testing) ===")
    for name, secs in sorted(timer.summary_seconds().items()):
        print(f"- {name}: {secs:,.2f} seconds")
    print(f"- total: {timer.total_seconds():,.2f} seconds")
    print(f"- scroll_pages: {total_chunk}")
    print(
        f"- temp_folder: files={temp_files}, size_bytes={temp_bytes} (~{temp_bytes/1024/1024:.2f} MB)"
    )
    print(
        f"- curated: files={curated_files}, size_bytes={curated_bytes} (~{curated_bytes/1024/1024:.2f} MB)"
    )

    print(
        f"Athena database: {CONFIG.athena_database}. Curated S3: s3://{CONFIG.test_bucket}/{CONFIG.curated_prefix}"
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

