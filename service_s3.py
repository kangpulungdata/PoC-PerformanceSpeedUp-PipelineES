import os
from typing import List

from s3_utils import copy_objects_concurrent, delete_prefix, list_objects


DL_BUCKET = os.getenv("DL_BUCKET", "datalake-internal-ruparupa")


def copy_s3_folder(source: str, dest: str) -> int:
	# source/dest in s3://bucket/prefix format
	src = source.replace("s3://", "")	dst = dest.replace("s3://", "")
	source_bucket, source_prefix = src.split("/", 1)
	dest_bucket, dest_prefix = dst.split("/", 1)
	return copy_objects_concurrent(source_bucket, source_prefix, dest_bucket, dest_prefix)


def delete_objects_from_s3_folder(bucket_name: str, folder_prefix: str) -> int:
	return delete_prefix(bucket_name, folder_prefix)


def get_last_subfolder_name(bucket_name: str, parent_folder_prefix: str) -> List[str]:
	# Return immediate child folder names under the parent prefix
	prefix = parent_folder_prefix if parent_folder_prefix.endswith('/') else parent_folder_prefix + '/'
	keys = list_objects(bucket_name, prefix)
	subfolders = set()
	for k in keys:
		if not k.startswith(prefix):
			continue
		remainder = k[len(prefix):]
		parts = remainder.split('/')
		if len(parts) > 1 and parts[0]:
			subfolders.add(parts[0])
	return sorted(subfolders)


def list_files_in_folder(bucket_name: str, folder_prefix: str) -> List[str]:
	return list_objects(bucket_name, folder_prefix)