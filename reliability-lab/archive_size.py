"""Compare legacy and segment serialization on the same stored bytes. No uploads."""
import json
from datetime import datetime
import boto3
from lakehouse.segments import write, read


class Compare:
    def __init__(self):
        self.results = {}
        self.bytes = 0
        self.objects = 0

    def put_object(self, Bucket, Key, Body, **_):
        self.objects += 1
        self.bytes += len(Body)
        for row in read(Body,Key):
            self.results[row["partition"],row["offset"]] = row


def main():
    client = boto3.client("s3",endpoint_url="http://minio:9000",region_name="us-east-1")
    rows, original = [], 0
    for page in client.get_paginator("list_objects_v2").paginate(
            Bucket="hydraflow", Prefix="bronze/kafka/hydro.environment.validated/"):
        for item in page.get("Contents",[]):
            key = item["Key"]
            if not key.endswith(".json"):
                continue
            if len(rows)>=5000:
                raise RuntimeError("Comparison is limited to 5000 legacy objects")
            row = json.loads(client.get_object(Bucket="hydraflow",Key=key)["Body"].read())
            original += item["Size"]
            stamp = datetime.fromisoformat(row["payload"]["ingestion_time"])
            rows.append((row, int(stamp.timestamp()*1000)))
    comparison = Compare()
    write(comparison,"hydraflow",rows,4194304,"gzip",True,3600)
    if not rows or comparison.results != {(row["partition"],row["offset"]):row for row,_ in rows}:
        raise RuntimeError("Envelope preservation failed")
    print(json.dumps(dict(inputs=len(rows),old_bytes=original,objects=comparison.objects,bytes=comparison.bytes)))


if __name__ == "__main__":
    main()
