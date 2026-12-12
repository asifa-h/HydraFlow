"""Executed inside the archiver using its existing bucket credentials."""
import boto3
from botocore.config import Config

store = boto3.client("s3", endpoint_url="http://minio:9000", region_name="us-east-1",
                     config=Config(connect_timeout=3, read_timeout=8, retries={"max_attempts": 1}))
pages = store.get_paginator("list_objects_v2").paginate(Bucket="hydraflow")
print(sum(item["Size"] for page in pages for item in page.get("Contents", [])))
