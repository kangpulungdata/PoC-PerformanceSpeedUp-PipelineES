import time
from typing import Optional

import boto3


def run_athena_query(query: str, *, database: str, output_s3: str, workgroup: Optional[str] = None, region: str = "ap-southeast-1") -> str:
    client = boto3.client("athena", region_name=region)
    start = client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": output_s3},
        WorkGroup=workgroup or "primary",
    )
    qid = start["QueryExecutionId"]

    while True:
        time.sleep(2.5)
        res = client.get_query_execution(QueryExecutionId=qid)
        state = res["QueryExecution"]["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            if state != "SUCCEEDED":
                reason = res["QueryExecution"]["Status"].get("StateChangeReason", "")
                raise RuntimeError(f"Athena query state={state} reason={reason}")
            return qid

