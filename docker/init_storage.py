"""Wait for RustFS and create the project bucket without deleting existing data."""

import os
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

client = boto3.client(
    "s3",
    endpoint_url="http://rustfs:9000",
    region_name="us-east-1",
    config=Config(
        s3={"addressing_style": "path"},
        retries={"max_attempts": 1},
        connect_timeout=3,
        read_timeout=3,
    ),
)
bucket = os.environ["S3_BUCKET"]
for attempt in range(60):
    try:
        client.list_buckets()
        break
    except (EndpointConnectionError, ClientError):
        if attempt == 59:
            raise
        time.sleep(2)

try:
    client.head_bucket(Bucket=bucket)
except ClientError as error:
    if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 404:
        raise
    client.create_bucket(Bucket=bucket)
print(f"Storage bucket ready: {bucket}")
