from __future__ import annotations

import time
from typing import Optional

import boto3
from botocore.exceptions import ClientError


def ensure_glue_database(glue, database_name: str):
    try:
        glue.get_database(Name=database_name)
        return False
    except glue.exceptions.EntityNotFoundException:
        glue.create_database(DatabaseInput={"Name": database_name})
        return True


def ensure_crawler(glue, name: str, role_arn: str, database: str, s3_target: str):
    # Create or update a crawler pointing to `s3_target` writing to `database`.
    try:
        glue.get_crawler(Name=name)
        glue.update_crawler(
            Name=name,
            Role=role_arn,
            DatabaseName=database,
            Targets={"S3Targets": [{"Path": s3_target}]},
            SchemaChangePolicy={
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "LOG"
            },
        )
        return False
    except glue.exceptions.EntityNotFoundException:
        glue.create_crawler(
            Name=name,
            Role=role_arn,
            DatabaseName=database,
            Targets={"S3Targets": [{"Path": s3_target}]},
            SchemaChangePolicy={
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "LOG"
            },
        )
        return True


def run_crawler_and_wait(glue, name: str, poll_seconds: int = 15, timeout_seconds: int = 3600):
    glue.start_crawler(Name=name)
    # Wait until crawler is ready again
    start = time.time()
    while True:
        info = glue.get_crawler(Name=name)["Crawler"]
        state = info.get("State")
        if state == "READY":
            return info
        if time.time() - start > timeout_seconds:
            raise TimeoutError(f"Crawler {name} did not complete in {timeout_seconds}s (last state={state})")
        time.sleep(poll_seconds)


def run_athena_query_and_wait(athena, query: str, database: str, output_s3: str, poll_seconds: int = 5, timeout_seconds: int = 1200):
    start_resp = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": output_s3},
    )
    qid = start_resp["QueryExecutionId"]
    start = time.time()
    while True:
        resp = athena.get_query_execution(QueryExecutionId=qid)
        status = resp["QueryExecution"]["Status"]["State"]
        if status in ("SUCCEEDED", "FAILED", "CANCELLED"):
            return status, qid
        if time.time() - start > timeout_seconds:
            raise TimeoutError(f"Athena query timeout after {timeout_seconds}s (id={qid})")
        time.sleep(poll_seconds)

