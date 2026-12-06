"""Wait for accepted rows from each demo dataset. Exit 2 signals normal startup lag."""
import json
import sys
import boto3

s3 = boto3.client("s3", endpoint_url="http://minio:9000", region_name="us-east-1")
expected = {"open-meteo-weather","open-meteo-history","open-meteo-flood","usgs-continuous","nwdp-level","nwdp-rain"}
seen = set()
for page in s3.get_paginator("list_objects_v2").paginate(Bucket="hydraflow",Prefix="bronze/kafka/hydro.environment.validated/"):
    for item in page.get("Contents", []):
        obj = s3.get_object(Bucket="hydraflow", Key=item["Key"])
        source = json.load(obj["Body"])["payload"]["source"]
        seen.add(source)
        if expected <= seen:
            break
    if expected <= seen:
        break
quarantine = s3.list_objects_v2(Bucket="hydraflow", Prefix="bronze/kafka/hydro.dead-letter/", MaxKeys=1)["KeyCount"]
sys.exit(0 if expected <= seen and quarantine else 2)
