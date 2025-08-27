#!/usr/bin/env bash

set -euo pipefail

# Allow overrides via env vars; fall back to defaults defined in config.py
export AWS_REGION="${AWS_REGION:-ap-southeast-1}"
export TEST_S3_BUCKET="${TEST_S3_BUCKET:-ruparupa-testing}"
export TEST_S3_ROOT_PREFIX="${TEST_S3_ROOT_PREFIX:-elasticsearch/improvement-testingES/}"
export TEST_ATHENA_DATABASE="${TEST_ATHENA_DATABASE:-ruparupa-testing}"
# Optional: set GLUE_ROLE_ARN to enable Glue crawler execution
export GLUE_ROLE_ARN="${GLUE_ROLE_ARN:-}"

python3 /workspace/run_testing_trace.py

