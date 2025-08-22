### Elasticsearch -> S3 (Parquet) -> Athena (Iceberg)

This pipeline extracts data from Elasticsearch, writes partitioned Parquet datasets to S3 concurrently, and loads/merges them into Iceberg tables in Athena for full CRUD support.

Key improvements:
- Parallel uploads per table using ThreadPool and Arrow datasets
- Efficient Parquet with zstd compression and multi-threaded writes
- Concurrent S3 copy/delete helpers
- Athena helpers to create Iceberg tables and run MERGE upserts

Env vars:
- `DL_BUCKET` default `datalake-internal-ruparupa`
- `DL_STAGE_PREFIX` default `structured/elasticsearch/temp_folder`
- `AWS_REGION` default `ap-southeast-1`
- `ATHENA_OUTPUT` S3 path for query results

Run:
1. `pip install -r requirements.txt`
2. Use your existing ES extraction to produce `tables` (list of lists). Call `parallel_inserting.insert_all_table_parallel(tables, partition_idx)` to write stage data.
3. Use `athena_iceberg` to create external stage tables if needed and Iceberg tables. Then call `upsert_into_iceberg_from_stage` per table.

Notes:
- Parquet is written as hive-style partitions: `.../<table>/snapshot_date=YYYYMMDD/run_id=<run>/part-*.parquet`
- Tune `UPLOAD_MAX_WORKERS` and `max_rows_per_file` in `s3_utils.write_parquet_dataset` as needed.