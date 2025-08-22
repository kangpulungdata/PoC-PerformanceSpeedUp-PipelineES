import os
import time
from typing import Dict, List, Optional

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import s3fs


ATHENA_OUTPUT = os.getenv("ATHENA_OUTPUT", "s3://datalake-internal-ruparupa/athena/query-results/")
ATHENA_WORKGROUP = os.getenv("ATHENA_WORKGROUP", "primary")
AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-1")


def _athena():
    return boto3.client("athena", region_name=AWS_REGION)


def _glue():
    return boto3.client("glue", region_name=AWS_REGION)


def ensure_database(db_name: str, location: Optional[str] = None) -> None:
    glue = _glue()
    try:
        glue.get_database(Name=db_name)
        return
    except glue.exceptions.EntityNotFoundException:
        pass
    params = {"Name": db_name}
    if location:
        params["CreateTableDefaultPermissions"] = []
    glue.create_database(DatabaseInput={"Name": db_name, "LocationUri": location} if location else {"Name": db_name})


_TYPE_MAP = {
    pa.string(): "string",
    pa.int8(): "tinyint",
    pa.int16(): "smallint",
    pa.int32(): "int",
    pa.int64(): "bigint",
    pa.float32(): "float",
    pa.float64(): "double",
    pa.bool_(): "boolean",
    pa.timestamp("ms"): "timestamp",
    pa.timestamp("us"): "timestamp",
}


def _arrow_to_athena(field: pa.Field) -> str:
    t = field.type
    if pa.types.is_string(t):
        return "string"
    if pa.types.is_integer(t):
        if pa.types.is_int64(t):
            return "bigint"
        if pa.types.is_int32(t):
            return "int"
        if pa.types.is_int16(t):
            return "smallint"
        return "tinyint"
    if pa.types.is_floating(t):
        return "double" if pa.types.is_float64(t) else "float"
    if pa.types.is_boolean(t):
        return "boolean"
    if pa.types.is_timestamp(t):
        return "timestamp"
    if pa.types.is_date(t):
        return "date"
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return "varbinary"
    # Fallback
    return "string"


def infer_schema_from_parquet(s3_uri: str) -> List[str]:
    fs = s3fs.S3FileSystem(anon=False, client_kwargs={"region_name": AWS_REGION})
    with fs.open(s3_uri, "rb") as f:
        pf = pq.ParquetFile(f)
        schema = pf.schema_arrow
    cols = []
    for field in schema:
        if field.name.startswith("_metadata"):
            continue
        cols.append(f"{field.name} {_arrow_to_athena(field)}")
    return cols


def start_query(sql: str, database: str) -> str:
    client = _athena()
    resp = client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
        WorkGroup=ATHENA_WORKGROUP,
    )
    return resp["QueryExecutionId"]


def wait_query(qid: str, timeout_s: int = 1800) -> None:
    client = _athena()
    start = time.time()
    while True:
        status = client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
        if status in ("SUCCEEDED", "FAILED", "CANCELLED"):
            if status != "SUCCEEDED":
                raise RuntimeError(f"Athena query {qid} {status}")
            return
        if time.time() - start > timeout_s:
            raise TimeoutError(f"Athena query {qid} timed out")
        time.sleep(3)


def create_external_parquet_table(
    database: str,
    table: str,
    location: str,
    sample_object_s3_uri: str,
    partition_cols: Optional[List[str]] = None,
) -> None:
    cols = infer_schema_from_parquet(sample_object_s3_uri)
    part = f"PARTITIONED BY ({', '.join(partition_cols)})" if partition_cols else ""
    sql = f"""
    CREATE EXTERNAL TABLE IF NOT EXISTS {database}.{table} (
        {', '.join(cols)}
    )
    {part}
    STORED AS PARQUET
    LOCATION '{location}'
    """
    qid = start_query(sql, database)
    wait_query(qid)


def create_iceberg_table(
    database: str,
    table: str,
    location: str,
    columns: List[str],
    partition_cols: Optional[List[str]] = None,
) -> None:
    part = f"PARTITIONED BY ({', '.join(partition_cols)})" if partition_cols else ""
    sql = f"""
    CREATE TABLE IF NOT EXISTS {database}.{table} (
        {', '.join(columns)}
    )
    LOCATION '{location}'
    TBLPROPERTIES (
      'table_type'='ICEBERG',
      'format'='PARQUET'
    )
    {part}
    """
    qid = start_query(sql, database)
    wait_query(qid)


def upsert_into_iceberg_from_stage(
    database: str,
    iceberg_table: str,
    stage_table: str,
    key_columns: List[str],
    all_columns: List[str],
) -> None:
    set_clause = ", ".join([f"t.{c}=s.{c}" for c in all_columns if c not in key_columns])
    columns_csv = ", ".join(all_columns)
    sql = f"""
    MERGE INTO {database}.{iceberg_table} t
    USING (SELECT {columns_csv} FROM {database}.{stage_table}) s
      ON { ' AND '.join([f't.{k}=s.{k}' for k in key_columns]) }
    WHEN MATCHED THEN
      UPDATE SET {set_clause}
    WHEN NOT MATCHED THEN
      INSERT ({columns_csv}) VALUES ({columns_csv})
    """
    qid = start_query(sql, database)
    wait_query(qid)