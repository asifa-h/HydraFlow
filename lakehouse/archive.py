"""Archive source bytes and broker records before committing each partition's offsets."""
import base64
import hashlib
import json
import time
import re
from pathlib import Path
from urllib.parse import unquote, urlparse

import boto3
from confluent_kafka import Consumer, KafkaError, KafkaException

BUCKET = "hydraflow"
TOPICS = ["hydro." + t for t in (
    "weather.raw", "rainfall.raw", "water-level.raw", "river-discharge.raw", "reservoir.raw",
    "official-alerts.raw", "station-metadata", "environment.validated", "dead-letter", "late-events", "environment.aggregated"
)]


def preserve_source(client, payload, known):
    meta = payload.get("metadata", {})
    uri = meta.get("raw_object_uri")
    if not uri or (uri, meta.get("trace_id")) in known:
        return
    path = Path(unquote(urlparse(uri).path))
    source, day, name = path.parts[-3:]
    if not (re.fullmatch(r"[a-z0-9-]+", source) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", day)
            and re.fullmatch(r"[a-f0-9]{64}\.json", name) and source == payload["source"]):
        raise ValueError("Invalid source object reference")
    body = (Path("/spool/bronze") / source / day / name).read_bytes()
    if hashlib.sha256(body).hexdigest() != name[:-5]:
        raise ValueError("Source checksum mismatch")
    client.put_object(Bucket=BUCKET, Key=f"bronze/source/{source}/{day}/{name}", Body=body)
    trace = meta["trace_id"]
    if not re.fullmatch(r"[0-9a-f-]{36}", trace):
        raise ValueError("Unexpected ingestion run identifier")
    if len(known) >= 4096:
        known.clear()
    known.add((uri, trace))


def sync_manifests(client, known, stamps):
    # A request can fail or return zero rows. Its provenance must survive without a Kafka record.
    for path in Path("/spool/manifests").glob("*.json"):
        stamp = (path.stat().st_mtime_ns, path.stat().st_size)
        if stamps.get(path.name) == stamp:
            continue
        body = path.read_bytes()
        run = json.loads(body)
        if not re.fullmatch(r"[0-9a-f-]{36}", run["trace_id"]) or path.stem != run["trace_id"]:
            raise ValueError("Invalid run manifest")
        for page in run["pages"]:
            preserve_source(client, {"source":run["source"], "metadata":{
                "raw_object_uri":page["raw_object_uri"],"trace_id":run["trace_id"]}}, known)
        client.put_object(Bucket=BUCKET,Key=f"bronze/manifests/{path.name}",Body=body)
        stamps[path.name] = stamp


def archive(client, msg, known):
    body = msg.value()
    try:
        data = json.loads(body) if body is not None else None
    except (UnicodeDecodeError, ValueError):
        data = None
    if isinstance(data, dict):
        preserve_source(client, data, known)
    key = msg.key().decode("utf-8", errors="replace") if msg.key() is not None else None
    row = {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(), "key": key,
           "payload": data, "raw_base64": base64.b64encode(body).decode() if body is not None else None}
    path = f"bronze/kafka/{msg.topic()}/{msg.partition()}/{msg.offset():020d}.json"
    client.put_object(Bucket=BUCKET, Key=path, Body=json.dumps(row).encode(), ContentType="application/json")


def main():
    client = boto3.client("s3", endpoint_url="http://minio:9000", region_name="us-east-1")
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "hydraflow-archive-v1",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe(TOPICS)
    known, stamps = set(), {}
    next_scan = 0.0
    try:
        while True:
            if time.monotonic() >= next_scan:
                sync_manifests(client, known, stamps)
                next_scan = time.monotonic() + 10
            batch = consumer.consume(100, timeout=2)
            for msg in batch:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(msg.error())
                archive(client, msg, known)
            if batch:
                consumer.commit(asynchronous=False)
                print(json.dumps({"action": "archived", "records": len(batch)}), flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
