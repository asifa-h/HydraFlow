"""Archive source bytes and broker records before committing each partition's offsets."""
import os
import signal
import threading
import hashlib
import json
import time
import re
from pathlib import Path
from urllib.parse import unquote, urlparse

import boto3
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from lakehouse.segments import encode, write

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


def persist(consumer, client, batch, known, target, compression, by_source, span):
    records, offsets = [], {}
    for msg in batch:
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise KafkaException(msg.error())
        row = encode(msg)
        if isinstance(row["payload"], dict):
            preserve_source(client, row["payload"], known)
        records.append((row,msg.timestamp()[1]))
        offsets[msg.topic(),msg.partition()] = msg.offset()+1
    if not records:
        return
    created = write(client, BUCKET, records, target, compression, by_source, span)
    committed = consumer.commit(offsets=[TopicPartition(t,p,o) for (t,p),o in offsets.items()],asynchronous=False)
    if any(part.error for part in committed):
        raise RuntimeError("Incomplete archive offset commit")
    print(json.dumps({"action":"archived","records":len(records),"objects":created}),flush=True)


def main():
    size = int(os.getenv("ARCHIVE_MESSAGES","500"))
    interval = float(os.getenv("ARCHIVE_SECONDS","2"))
    target = int(os.getenv("ARCHIVE_BYTES","4194304"))
    compression = os.getenv("ARCHIVE_COMPRESSION","gzip")
    by_source = os.getenv("ARCHIVE_BY_SOURCE","1") == "1"
    span = int(os.getenv("ARCHIVE_GROUP_SECONDS","3600"))
    if not (1 <= size <= 5000 and .1 <= interval <= 30 and 1024 <= target <= 16777216
            and compression in ("gzip","none") and 1 <= span <= 86400):
        raise ValueError("Invalid archive limits")
    client = boto3.client("s3", endpoint_url="http://minio:9000", region_name="us-east-1")
    consumer = Consumer({"bootstrap.servers":"kafka:9092","group.id":"hydraflow-archive-v1",
                         "enable.auto.commit":False,"enable.auto.offset.store":False,"auto.offset.reset":"earliest",
                         "queued.max.messages.kbytes":16384})
    consumer.subscribe(TOPICS)
    known, stamps = set(), {}
    stopped = threading.Event()
    signal.signal(signal.SIGTERM,lambda *_: stopped.set())
    signal.signal(signal.SIGINT,lambda *_: stopped.set())
    next_scan = 0.0
    try:
        while not stopped.is_set():
            if time.monotonic() >= next_scan:
                sync_manifests(client, known, stamps)
                next_scan = time.monotonic() + 10
            batch, buffered = [], 0
            deadline = time.monotonic()+interval
            while len(batch)<size and buffered<8388608 and not stopped.is_set():
                remaining = deadline-time.monotonic()
                if remaining<=0:
                    break
                item = consumer.poll(min(.25,remaining))
                if item is not None:
                    batch.append(item)
                    buffered += len(item.value() or b"")
            persist(consumer,client,batch,known,target,compression,by_source,span)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
