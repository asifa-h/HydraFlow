"""Run in the archiver container after a successful batch with USGS records."""
import base64
import hashlib
import json
from urllib.request import urlopen
from urllib.parse import urlparse
from pathlib import PurePosixPath

import boto3
from lakehouse.segments import lookup
from confluent_kafka import Consumer, TopicPartition


def get(client, key):
    return client.get_object(Bucket="hydraflow", Key=key)["Body"].read()


def main():
    with urlopen("http://api:8000/api/v1/observations?source=usgs-continuous&kind=river_water_level&limit=1", timeout=10) as response:
        event = json.load(response)["items"][0]["payload"]
    assert event["data_origin"] == "observed" and event["quality"]["status"] == "validated"
    meta = event["metadata"]
    assert not meta["is_synthetic"]
    client = boto3.client("s3", endpoint_url="http://minio:9000", region_name="us-east-1")
    tail = PurePosixPath(urlparse(meta["raw_object_uri"]).path).parts[-3:]
    raw = get(client, "bronze/source/" + "/".join(tail))
    manifest = json.loads(get(client, "bronze/manifests/" + meta["trace_id"] + ".json"))
    assert hashlib.sha256(raw).hexdigest() in {p["sha256"] for p in manifest["pages"]}
    upstream = next(f for f in json.loads(raw)["features"] if f["id"] == meta["feature_id"])
    assert float(upstream["properties"]["value"]) == event["measurement"]["original_value"]
    k = meta["kafka"]
    archived = lookup(client,"hydraflow",k["topic"],k["partition"],k["offset"])
    assert archived["payload"]["event_id"] == event["event_id"]
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "hydraflow-readonly-smoke", "enable.auto.commit": False})
    try:
        consumer.assign([TopicPartition(k["topic"], k["partition"], k["offset"])])
        msg = consumer.poll(15)
        assert msg is not None and not msg.error()
        assert msg.value() == base64.b64decode(archived["raw_base64"])
    finally:
        consumer.close()
    with urlopen("http://api:8000/api/v1/batches",timeout=10) as response:
        batch = json.load(response)[0]
    for table, key in [("silver/measurements","silver_snapshot"),("gold/daily","gold_snapshot")]:
        objects = client.list_objects_v2(Bucket="hydraflow",Prefix="warehouse/"+table+"/metadata/")
        assert any(("snap-"+str(batch[key])+"-") in item["Key"] for item in objects["Contents"])
    assert client.list_objects_v2(Bucket="hydraflow",Prefix="bronze/kafka/hydro.dead-letter/",MaxKeys=1)["KeyCount"] > 0
    print(json.dumps({"event_id":event["event_id"],"upstream_feature":meta["feature_id"],"kafka":k,
                      "silver_snapshot":batch["silver_snapshot"],"gold_snapshot":batch["gold_snapshot"],"result":"passed"}))


if __name__ == "__main__":
    main()
