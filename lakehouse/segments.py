"""Lossless Kafka envelopes with deterministic object keys and bounded local buffering."""
import base64
import gzip
import hashlib
import json
import re
from collections import defaultdict
from datetime import datetime, timezone


def encode(msg):
    body = msg.value()
    try:
        data = json.loads(body) if body is not None else None
    except (UnicodeDecodeError, ValueError):
        data = None
    key = msg.key().decode("utf-8", errors="replace") if msg.key() is not None else None
    return {"topic":msg.topic(), "partition":msg.partition(), "offset":msg.offset(), "key":key,
            "payload":data, "raw_base64":base64.b64encode(body).decode() if body is not None else None}


def write(client, bucket, records, target, compression, by_source, span):
    groups = defaultdict(list)
    for row, timestamp in records:
        payload = row["payload"]
        source = payload.get("source") if isinstance(payload,dict) else None
        if not by_source or not isinstance(source,str) or not re.fullmatch("[a-z0-9-]{1,80}",source):
            source = "mixed"
        day = datetime.fromtimestamp(max(timestamp,0)//1000//span*span, timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        groups[row["topic"],row["partition"],source,day].append(row)
    created = 0
    for (topic, partition, source, day), items in groups.items():
        def flush(part):
            raw = b"".join(line for _,line in part)
            digest = hashlib.sha256(raw).hexdigest()
            lo,hi = part[0][0],part[-1][0]
            path = f"bronze/kafka/{topic}/{partition}/{lo:020d}-{hi:020d}-{day}-{source}-{digest}.jsonl"
            if compression == "gzip":
                raw = gzip.compress(raw, compresslevel=5, mtime=0)
                path += ".gz"
            client.put_object(Bucket=bucket,Key=path,Body=raw,ContentType="application/octet-stream",
                              Metadata={"sha256-uncompressed":digest,"records":str(len(part))})
        chunk, size = [], 0
        for row in sorted(items,key=lambda r:r["offset"]):
            line = json.dumps(row,separators=(",",":")).encode()+b"\n"
            if chunk and size + len(line) > target:
                flush(chunk)
                created += 1
                chunk, size = [], 0
            chunk.append((row["offset"],line))
            size += len(line)
        if chunk:
            flush(chunk)
            created += 1
    return created


def read(data, name):
    if name.endswith(".gz"):
        data = gzip.decompress(data)
    if ".jsonl" in name:
        expected = name.split(".jsonl")[0].rsplit("-",1)[-1]
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError("Corrupt archive segment")
    for line in data.splitlines():
        if line:
            yield json.loads(line)


def lookup(client, bucket, topic, partition, offset):
    prefix = f"bronze/kafka/{topic}/{partition}/"
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket,Prefix=prefix):
        for item in page.get("Contents",[]):
            key = item["Key"]
            match = re.match(r"(\d{20})(?:-(\d{20})-)?",key[len(prefix):])
            if not match or not int(match[1]) <= offset <= int(match[2] or match[1]):
                continue
            data = client.get_object(Bucket=bucket,Key=key)["Body"].read()
            for row in read(data,key):
                if (row["topic"],row["partition"],row["offset"]) == (topic,partition,offset):
                    return row
    raise LookupError("Kafka coordinate missing from archive")
