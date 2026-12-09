"""
S3 Connectivity Diagnostics
===========================

Verifies connectivity between the Python application
environment and S3-compatible object storage.

Purpose:
    Detect storage connectivity, authentication, and
    configuration problems before pipeline execution.

Implementation:
    Uses the boto3 S3 client.
"""

import boto3

from apps.common.config import s3_config


def main() -> None:
    client = boto3.client(
        "s3",
        endpoint_url=s3_config.endpoint,
        aws_access_key_id=s3_config.access_key,
        aws_secret_access_key=s3_config.secret_key,
        region_name=s3_config.region,
        config=boto3.session.Config(s3={"addressing_style": "path"}),
    )

    print(f"S3 endpoint: {s3_config.endpoint}")

    response = client.list_buckets()

    buckets = [bucket["Name"] for bucket in response["Buckets"]]

    print(f"Available buckets: {buckets}")

    if s3_config.bucket not in buckets:
        raise RuntimeError(f"Bucket '{s3_config.bucket}' does not exist")

    print("S3 connectivity check: PASSED")


if __name__ == "__main__":
    main()
