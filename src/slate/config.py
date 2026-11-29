"""Shared settings. Environment variables override the local docker-compose defaults."""

import os

KAFKA_BOOTSTRAP = os.environ.get("SLATE_KAFKA_BOOTSTRAP", "localhost:9092")
RAW_EVENTS_TOPIC = "raw.events"
RAW_EVENTS_PARTITIONS = 6

# S3 archive. Locally this is LocalStack; for real AWS, unset SLATE_S3_ENDPOINT and use
# normal AWS credentials.
S3_ENDPOINT = os.environ.get("SLATE_S3_ENDPOINT", "http://localhost:4566") or None
S3_REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
ARCHIVE_BUCKET = os.environ.get("SLATE_ARCHIVE_BUCKET", "slate-raw-archive")
ARCHIVER_GROUP_ID = "slate-archiver"
