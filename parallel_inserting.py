import os
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Dict, List

import pandas as pd

from s3_utils import write_parquet_dataset


AWS_BUCKET = os.getenv("DL_BUCKET", "datalake-internal-ruparupa")
BASE_PREFIX = os.getenv("DL_STAGE_PREFIX", "structured/elasticsearch/temp_folder")
MAX_WORKERS = int(os.getenv("UPLOAD_MAX_WORKERS", "8"))


def _to_df(obj_list: List[Dict]) -> pd.DataFrame:
    if not obj_list:
        return pd.DataFrame()
    return pd.DataFrame(obj_list)


def insert_all_table_parallel(tables: List[List[Dict]], init_partition: int, aws_access_key_id=None, aws_secret_access_key=None) -> Dict[str, str]:
    """
    Upload all tables concurrently to S3 as partitioned Parquet datasets.
    Returns mapping of table_name -> written_prefix for further processing.
    """
    run_id = f"{init_partition:06d}-{uuid.uuid4().hex[:8]}"
    snapshot_date = datetime.utcnow().strftime("%Y%m%d")

    table_map = {
        "can_gosend": tables[0],
        "delivery_method": tables[1],
        "product_flat_all": tables[2],
        "product_flat": tables[3],
        "product_flat_2_attribute_variant": tables[4],
        "product_flat_2_gtins_variant": tables[5],
        "product_flat_image": tables[6],
        "product_flat_video": tables[7],
        "express_courier": tables[8],
        "lock_express_courier": tables[9],
        "product_flat_2_attribute": tables[10],
        "product_flat_2_category": tables[11],
        "product_flat_2_category_ahi": tables[12],
        "product_flat_2_category_hci": tables[13],
        "product_flat_2_category_tgi": tables[14],
        "product_flat_extra_info": tables[15],
        "product_flat_image_transparent": tables[16],
    }

    results: Dict[str, str] = {}

    def _upload(name: str, data_list: List[Dict]) -> (str, str):
        df = _to_df(data_list)
        prefix = write_parquet_dataset(
            table_name=name,
            df=df,
            bucket=AWS_BUCKET,
            base_prefix=BASE_PREFIX,
            snapshot_date=snapshot_date,
            run_id=run_id,
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
        )
        return name, prefix

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(_upload, name, data): name for name, data in table_map.items()}
        for fut in as_completed(futures):
            name, prefix = fut.result()
            results[name] = prefix

    return results