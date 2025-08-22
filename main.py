import os
import sys
from datetime import datetime
from typing import Dict, List

from service_s3 import delete_objects_from_s3_folder, copy_s3_folder, get_last_subfolder_name, list_files_in_folder
from s3_utils import list_objects
from athena_iceberg import (
	ensure_database,
	create_external_parquet_table,
	create_iceberg_table,
	upsert_into_iceberg_from_stage,
	infer_schema_from_parquet,
)

# Optional: use user's existing extractor if present
try:
	import services as servicesClient  # type: ignore
	import parallel_inserting as insertingClient
except Exception:
	servicesClient = None
	insertingClient = None


DL_BUCKET = os.getenv("DL_BUCKET", "datalake-internal-ruparupa")
STAGE_PREFIX = os.getenv("DL_STAGE_PREFIX", "structured/elasticsearch/temp_folder/")
CURATED_PREFIX = os.getenv("DL_CURATED_PREFIX", "structured/elasticsearch/curated/")
BACKUP_ROOT = os.getenv("DL_BACKUP_ROOT", "structured/elasticsearch/backup/")
ATHENA_STAGE_DB = os.getenv("ATHENA_STAGE_DB", "es_stage")
ATHENA_ICE_DB = os.getenv("ATHENA_ICE_DB", "es_ice")

KEYS_MAP: Dict[str, List[str]] = {
	"product_flat": ["sku"],
	"product_flat_all": ["sku"],
	"product_flat_extra_info": ["sku", "product_id"],
	"product_flat_2_attribute": ["product_id", "attribute_id", "option_id"],
	"product_flat_2_attribute_variant": ["sku", "attribute_id", "option_id"],
	"product_flat_2_category": ["product_id", "category_id"],
	"product_flat_2_category_ahi": ["product_id", "category_id"],
	"product_flat_2_category_hci": ["product_id", "category_id"],
	"product_flat_2_category_tgi": ["product_id", "category_id"],
	"product_flat_2_gtins_variant": ["sku", "gtin"],
	"product_flat_image": ["sku", "image_url"],
	"product_flat_image_transparent": ["sku", "image_url"],
	"product_flat_video": ["sku", "video_url"],
	"can_gosend": ["sku", "delivery_method"],
	"delivery_method": ["sku", "delivery_method"],
	"express_courier": ["sku", "carrier_id"],
	"lock_express_courier": ["sku", "carrier_id"],
}


def _first_parquet_key(prefix: str) -> str:
	keys = list_objects(DL_BUCKET, prefix)
	for k in keys:
		if k.endswith('.parquet'):
			return f"s3://{DL_BUCKET}/{k}"
	raise RuntimeError(f"No parquet found under s3://{DL_BUCKET}/{prefix}")


def _only_column_names(columns_with_types: List[str]) -> List[str]:
	return [c.split()[0] for c in columns_with_types]


def run_extraction_if_available() -> None:
	if servicesClient is None or insertingClient is None:
		print('Extractor modules not present; skipping ES -> stage step.')
		return
	print(datetime.now())
	print('Clearing stage prefix')
	delete_objects_from_s3_folder(DL_BUCKET, STAGE_PREFIX)
	print('Extracting from Elasticsearch and uploading in parallel to stage...')
	total_chunk = servicesClient.execute_task()
	print(f'Extraction finished, chunks: {total_chunk}')


def backup_curated() -> None:
	date = datetime.utcnow().strftime('%Y%m%d')
	backup_prefix = os.path.join(BACKUP_ROOT, date, '')
	src = f"s3://{DL_BUCKET}/{CURATED_PREFIX}"
	dst = f"s3://{DL_BUCKET}/{backup_prefix}"
	print(f'Backing up curated to {dst}')
	copy_s3_folder(src, dst)


def stage_to_curated() -> None:
	print('Clearing curated/')
	delete_objects_from_s3_folder(DL_BUCKET, CURATED_PREFIX)
	print('Copying stage -> curated concurrently')
	src = f"s3://{DL_BUCKET}/{STAGE_PREFIX}"
	dst = f"s3://{DL_BUCKET}/{CURATED_PREFIX}"
	copy_s3_folder(src, dst)


def load_to_iceberg() -> None:
	print('Ensuring Athena databases')
	ensure_database(ATHENA_STAGE_DB)
	ensure_database(ATHENA_ICE_DB)

	print('Discovering curated tables')
	tables = get_last_subfolder_name(DL_BUCKET, CURATED_PREFIX)
	for table in tables:
		print(f'Processing table {table}')
		curated_table_prefix = f"{CURATED_PREFIX}{table}/"
		sample = _first_parquet_key(curated_table_prefix)
		location_curated = f"s3://{DL_BUCKET}/{curated_table_prefix}"

		# Create external stage table on curated
		stage_table = f"stg_{table}"
		try:
			create_external_parquet_table(
				database=ATHENA_STAGE_DB,
				table=stage_table,
				location=location_curated,
				sample_object_s3_uri=sample,
				partition_cols=["snapshot_date", "run_id"],
			)
		except Exception:
			# might already exist but different schema; continue
			pass

		# Create Iceberg table if not exists
		columns_with_types = infer_schema_from_parquet(sample)
		try:
			create_iceberg_table(
				database=ATHENA_ICE_DB,
				table=table,
				location=f"s3://{DL_BUCKET}/{CURATED_PREFIX}{table}_ice/",
				columns=columns_with_types,
				partition_cols=["snapshot_date"],
			)
		except Exception:
			pass

		# Merge into Iceberg
		all_columns = _only_column_names(columns_with_types)
		key_cols = KEYS_MAP.get(table, [all_columns[0]])
		upsert_into_iceberg_from_stage(
			database=ATHENA_ICE_DB,
			iceberg_table=table,
			stage_table=f"{ATHENA_STAGE_DB}.{stage_table}",
			key_columns=key_cols,
			all_columns=all_columns,
		)


def main() -> None:
	print('Starting pipeline run')
	backup_curated()
	run_extraction_if_available()
	stage_to_curated()
	load_to_iceberg()
	print('Pipeline finished')


if __name__ == '__main__':
	main()