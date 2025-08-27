"""
Centralized configuration for the Elasticsearch → S3 testing/trace run.

Adjust only in this file to redirect S3 targets or Athena database during a
testing session. This file does not change production behavior because it is
used only by the testing runner.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class TestingConfig:
    aws_region: str = os.getenv("AWS_REGION", "ap-southeast-1")

    # S3 target for testing
    # Example: s3://ruparupa-testing/elasticsearch/improvement-testingES/
    test_bucket: str = os.getenv("TEST_S3_BUCKET", "ruparupa-testing")
    test_root_prefix: str = os.getenv(
        "TEST_S3_ROOT_PREFIX", "elasticsearch/improvement-testingES/"
    )

    # Athena/Glue database name for testing
    athena_database: str = os.getenv("TEST_ATHENA_DATABASE", "ruparupa-testing")

    # Optional Athena output location for query scratch (kept inside testing root)
    athena_output_s3: str = os.getenv(
        "TEST_ATHENA_OUTPUT_S3",
        "s3://ruparupa-testing/elasticsearch/improvement-testingES/athena-output/",
    )

    # Optional: ARN of an IAM role that Glue crawler can assume.
    glue_role_arn: str | None = os.getenv("GLUE_ROLE_ARN")

    # Operational knobs
    chunk_threshold: int = int(os.getenv("SCROLL_PAGE_THRESHOLD", "300"))
    pause_between_scroll_checks_seconds: int = int(
        os.getenv("PAUSE_BETWEEN_SCROLL_CHECKS_SECONDS", "120")
    )

    @property
    def temp_prefix(self) -> str:
        return f"{self.test_root_prefix}temp_folder/"

    @property
    def curated_prefix(self) -> str:
        return f"{self.test_root_prefix}curated/"

    def backup_prefix_for(self, yyyymmdd: str) -> str:
        return f"{self.test_root_prefix}backup/{yyyymmdd}/"

    @property
    def s3_temp_uri(self) -> str:
        return f"s3://{self.test_bucket}/{self.temp_prefix}"

    @property
    def s3_curated_uri(self) -> str:
        return f"s3://{self.test_bucket}/{self.curated_prefix}"

    def s3_backup_uri_for(self, yyyymmdd: str) -> str:
        return f"s3://{self.test_bucket}/{self.backup_prefix_for(yyyymmdd)}"


CONFIG = TestingConfig()

