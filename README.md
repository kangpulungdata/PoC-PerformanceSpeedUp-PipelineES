### Elasticsearch -> S3 (Parquet) -> Athena (Iceberg)

This pipeline extracts from Elasticsearch, writes partitioned Parquet datasets to S3 concurrently, and loads/merges them into Iceberg tables in Athena for CRUD (MERGE/DELETE/UPDATE) capability.

#### What changed
- **Parallel uploads**: use `parallel_inserting.insert_all_table_parallel` (Arrow dataset writes with zstd; multi-threaded)
- **Concurrent S3 ops**: `s3_utils.delete_prefix` and `copy_objects_concurrent` for fast cleanup and copies
- **Athena helpers**: `athena_iceberg.py` to create databases/tables and perform MERGE upserts
- **End-to-end**: `main.py` orchestrates backup -> extract -> stage->curated -> Iceberg upsert

#### Install
```bash
pip install -r requirements.txt
```

#### Run
```bash
python main.py
```

Environment variables (override as needed):
- `DL_BUCKET` default `datalake-internal-ruparupa`
- `DL_STAGE_PREFIX` default `structured/elasticsearch/temp_folder/`
- `DL_CURATED_PREFIX` default `structured/elasticsearch/curated/`
- `DL_BACKUP_ROOT` default `structured/elasticsearch/backup/`
- `AWS_REGION` default `ap-southeast-1`
- `ATHENA_OUTPUT` S3 path for query results
- `ATHENA_STAGE_DB` default `es_stage`
- `ATHENA_ICE_DB` default `es_ice`
- `UPLOAD_MAX_WORKERS` parallel uploads (default 8)

#### Migration notes
- Stage layout: `s3://<DL_BUCKET>/<DL_STAGE_PREFIX>/<table>/snapshot_date=YYYYMMDD/run_id=<uid>/part-*.parquet`
- Curated layout mirrors stage without `run_id` filtering. Tables are external in `ATHENA_STAGE_DB` with partitions `snapshot_date`, `run_id`.
- Iceberg tables live in `ATHENA_ICE_DB`. They are created once with schema inferred from curated parquet. Upserts use a key per table (see `KEYS_MAP` in `main.py`). Adjust keys if needed.
- To add a new table, ensure the extractor emits it, then update `KEYS_MAP` if the primary key differs.
- For breaking schema changes, recreate the Iceberg table or use `ALTER TABLE` in Athena.

#### Operational runbook
1. Ensure AWS creds and `ATHENA_OUTPUT` are configured.
2. Run `python main.py`. Steps executed:
   - Backup curated to dated folder
   - Clear stage; extract and upload from ES in parallel (skipped if custom `services` is absent)
   - Clear curated; copy staged parquet to curated concurrently
   - Ensure Athena databases; create/refresh external stage tables
   - Create Iceberg tables if absent; MERGE upserts from stage into Iceberg
3. Validate in Athena:
   - Query `es_ice.<table>`
   - Partitions: `SHOW PARTITIONS es_stage.stg_<table>`

Troubleshooting:
- Missing parquet in curated will raise an error when creating tables; verify stage copy finished.
- Tune `UPLOAD_MAX_WORKERS` and consider larger `max_rows_per_file` in `s3_utils.write_parquet_dataset` for fewer S3 objects.