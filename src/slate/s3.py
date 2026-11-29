"""S3 client setup shared by the archiver and its tools."""

import os

import boto3
from botocore.exceptions import ClientError

from slate.config import S3_ENDPOINT, S3_REGION


def client():
    """An S3 client for LocalStack (default) or real AWS (when SLATE_S3_ENDPOINT is empty).

    LocalStack accepts any credentials, so dummy ones are used when none are set. This also
    keeps real AWS credentials in your environment from being needed locally.
    """
    kwargs = {"region_name": S3_REGION}
    if S3_ENDPOINT:
        kwargs["endpoint_url"] = S3_ENDPOINT
        kwargs["aws_access_key_id"] = os.environ.get("AWS_ACCESS_KEY_ID", "test")
        kwargs["aws_secret_access_key"] = os.environ.get("AWS_SECRET_ACCESS_KEY", "test")
    return boto3.client("s3", **kwargs)


def ensure_bucket(s3, bucket: str) -> None:
    """Create the bucket if it doesn't exist. (Terraform will own this in a later phase.)"""
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
            raise
        if S3_REGION == "us-east-1":
            s3.create_bucket(Bucket=bucket)
        else:  # every other region must be named explicitly
            s3.create_bucket(
                Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": S3_REGION}
            )


def read_prefix(s3, bucket: str, prefix: str) -> dict[str, bytes]:
    """Every object under a prefix: {key: body}."""
    objects: dict[str, bytes] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            objects[item["Key"]] = s3.get_object(Bucket=bucket, Key=item["Key"])["Body"].read()
    return objects
