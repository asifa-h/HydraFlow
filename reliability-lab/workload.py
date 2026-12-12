"""Private, deterministic synthetic workload. No Docker API or external data sources."""
import hashlib
import json
import math
import os
import queue
import random
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import urlopen

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path("/results")
RAW = "hydro.rainfall.raw"
GOOD = "hydro.environment.validated"
BAD = "hydro.dead-letter"
LATE = "hydro.late-events"
PARTS = range(3)
BROKER = {"bootstrap.servers": "kafka:9092"}
JM = "http://jobmanager:8081"
TOPICS = [RAW, GOOD, BAD, LATE, "hydro.environment.aggregated", "hydro.weather.raw",
          "hydro.water-level.raw", "hydro.river-discharge.raw", "hydro.reservoir.raw"]


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def save(name, report):
    tmp = ROOT / (name + ".tmp")
    tmp.write_text(json.dumps(report, indent=2))
    tmp.replace(ROOT / name)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def init():
    admin = AdminClient(BROKER)
    for future in admin.create_topics([NewTopic(t, 3, 1) for t in TOPICS]).values():
        future.result(20)
    for _ in range(45):
        try:
            if json.load(urlopen(JM + "/overview", timeout=2))["taskmanagers"] == 1:
                return
        except OSError:
            pass
        time.sleep(1)
    raise TimeoutError("Flink worker registration")


def events(c):
    rng = random.Random(c["seed"])
    previous = None
    start = datetime(2020, 1, 2, tzinfo=timezone.utc)
    for seq in range(c["count"]):
        roll = rng.randrange(10000) / 100
        if previous and roll < c["duplicates"]:
            yield previous
            continue
        roll -= c["duplicates"]
        invalid = 0 <= roll < c["invalid"]
        late = c["invalid"] <= roll < c["invalid"] + c["late"]
        kind = ("bad_unit", "malformed", "version")[seq % 3] if invalid else "late" if late else "valid"
        identity = f'{c["project"]}:{c["seed"]}:{seq}'
        eid = hashlib.sha256(identity.encode()).hexdigest()
        sensor = f'synthetic-{seq % c["sensors"]}'
        key = "recovery-lab:" + sensor
        partition = 0 if rng.randrange(100) < c["skew"] else seq % 3
        value = rng.randrange(500) / 10
        event_time = start + timedelta(seconds=seq / c["rate"], hours=-3 if late else 0)
        event = {
            "event_id": eid, "record_key": key, "sensor_id": sensor, "event_type": "rain",
            "schema_version": "9.9.9" if kind == "version" else "1.0.0",
            "source": "recovery-lab", "source_type": "simulator", "data_origin": "synthetic",
            "event_time": event_time.isoformat(), "ingestion_time": utc(),
            "forecast_issue_time": None, "forecast_valid_time": None,
            "location": {"latitude": 13.0, "longitude": 80.0, "kind": "synthetic_sensor"},
            "measurement": {"value": value, "unit": "invalid" if kind == "bad_unit" else "mm",
                            "original_value": value, "original_unit": "mm", "reference_datum": None},
            "quality": {"status": "raw", "flags": ["synthetic"]},
            "metadata": {"trace_id": c["project"], "is_synthetic": True, "logical_id": eid,
                         "revision": "1", "source_record_id": identity, "raw_object_uri": None}}
        body = json.dumps(event, separators=(",", ":")).encode()
        if kind == "malformed":
            body = body[:-1]
        require(len(body) <= c["bytes"], "Increase Bytes to fit event envelope")
        row = (eid, kind, key, partition, body.ljust(c["bytes"]))
        if not invalid:
            previous = row
        yield row


def produce(c, start, delivered, stop):
    producer = Producer({**BROKER, "acks": "all", "enable.idempotence": True,
                         "linger.ms": 4, "delivery.timeout.ms": 30000})
    try:
        for seq, (eid, kind, key, part, body) in enumerate(events(c)):
            # Compress the emission portion of each second for bursts. Retain mean target rate.
            target = start + seq // c["rate"] + seq % c["rate"] / (c["rate"] * c["burst"])
            while (wait := target - time.time()) > 0:
                producer.poll(min(0.01, wait))
            if stop.is_set():
                return
            sent = time.time()
            def ack(err, msg, row=(seq, eid, kind, part, sent, hashlib.sha256(body).hexdigest())):
                delivered.put(str(err) if err else (*row, msg.offset(), time.time()))
            producer.produce(RAW, key=key, value=body, partition=part, on_delivery=ack)
            producer.poll(0)
        require(not producer.flush(32), "Producer flush timed out")
    except Exception as exc:
        delivered.put(str(exc))
    finally:
        delivered.put(None)


def ledger(path):
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE ack(seq INTEGER PRIMARY KEY,id TEXT,kind TEXT,p INTEGER,sent REAL,
                         digest TEXT,o INTEGER,acked REAL,UNIQUE(p,o));
        CREATE INDEX ack_id ON ack(id);
        CREATE TABLE output(id TEXT,route TEXT,p INTEGER,o INTEGER,seen REAL,code TEXT);
        CREATE INDEX output_coord ON output(p,o);
        CREATE INDEX output_id ON output(id,route);
        CREATE VIEW expected AS SELECT id,min(sent) sent,kind,
            CASE WHEN kind IN ('valid','late') THEN 'ok' ELSE 'dlq' END route FROM ack GROUP BY id;
        CREATE VIEW missing AS SELECT id,route FROM expected EXCEPT SELECT id,route FROM output WHERE route!='late';
        CREATE VIEW unexpected AS SELECT id,route FROM output EXCEPT SELECT id,route FROM expected;
        CREATE VIEW first_seen AS SELECT e.id,e.route,e.sent,min(r.seen) seen FROM expected e
            JOIN output r ON e.id=r.id AND e.route=r.route GROUP BY e.id,e.route,e.sent;
    """)
    return db


def reconcile(db, result):
    def scalar(sql, params=()):
        return db.execute(sql, params).fetchone()[0]

    checks = {
        "missing": "SELECT id FROM missing",
        "unexpected": """SELECT id FROM unexpected WHERE route!='late' OR id NOT IN
                          (SELECT id FROM expected WHERE kind='late')""",
        "coordinate_errors": """SELECT r.id FROM output r LEFT JOIN ack a ON r.p=a.p AND r.o=a.o
                             WHERE a.id IS NULL OR a.id!=r.id OR
                             (r.route='dlq' AND r.code!=CASE WHEN a.kind='malformed' THEN 'MALFORMED_JSON' ELSE 'CONTRACT' END)"""}
    for key, sql in checks.items():
        result[key] = scalar(f"SELECT count(*) FROM ({sql})")
        result[key + "_examples"] = [r[0] for r in db.execute(sql + " LIMIT 10")]
    result.update(acknowledged=scalar("SELECT count(*) FROM ack"),
                  unique_input=scalar("SELECT count(*) FROM expected"),
                  input_kinds=dict(db.execute("SELECT kind,count(*) FROM expected GROUP BY kind")),
                  expected_valid=scalar("SELECT count(*) FROM expected WHERE route='ok'"),
                  expected_invalid=scalar("SELECT count(*) FROM expected WHERE route='dlq'"),
                  unique_valid=scalar("SELECT count(DISTINCT id) FROM output WHERE route='ok'"),
                  unique_rejected=scalar("SELECT count(DISTINCT id) FROM output WHERE route='dlq'"),
                  validated=scalar("SELECT count(*) FROM output WHERE route='ok'"),
                  dead_letters=scalar("SELECT count(*) FROM output WHERE route='dlq'"),
                  late_side_unique=scalar("SELECT count(DISTINCT id) FROM output WHERE route='late'"),
                  late_side_outputs=scalar("SELECT count(*) FROM output WHERE route='late'"),
                  partitions=dict(db.execute("SELECT p,count(*) FROM ack GROUP BY p")))
    result["duplicate_inputs"] = result["acknowledged"] - result["unique_input"]
    result["duplicate_outputs"] = result["validated"] + result["dead_letters"] - result["unique_valid"] - result["unique_rejected"]
    result["late_without_side_output"] = result["input_kinds"].get("late", 0) - result["late_side_unique"]
    cut = result.get("injected", result["finish"])
    restored = result.get("running_at", result["finish"])
    for period, a, b in (("all", result["start"], result["finish"]), ("baseline", result["start"], cut),
                         ("after_restart", restored, result["finish"])):
        if b <= a:
            continue
        where = " FROM first_seen WHERE seen>=? AND seen<?"
        n = scalar("SELECT count(*)" + where, (a, b))
        if n:
            result[period] = {"unique_per_s": round(n/(b-a), 3), "unique": n,
                "latency_ms": {f"p{p}": round(scalar("SELECT (seen-sent)*1000" + where +
                                " ORDER BY 1 LIMIT 1 OFFSET ?", (a, b, math.ceil(n*p/100)-1)), 3)
                               for p in (50, 95, 99)}}
    require(not any(result[k] for k in checks), "ID, route or coordinate mismatch")


def record(db, msg, stream):
    require(not msg.error(), str(msg.error()))
    seen = time.time()
    value = json.loads(msg.value())
    if msg.topic() == BAD:
        k = value["kafka"]
        ack = db.execute("SELECT id,digest FROM ack WHERE p=? AND o=?", (k["partition"], k["offset"])).fetchone()
        # Callback delivery can trail a very fast sink. Recover malformed identity from its envelope.
        raw = value["original"].encode()
        source = json.loads(raw.rstrip() + b"}") if value["error_code"] == "MALFORMED_JSON" else json.loads(raw)
        if ack:
            require(ack[1] == hashlib.sha256(raw).hexdigest(), "DLQ bytes changed")
        route = "dlq"
    else:
        source = value
        k = value["metadata"]["kafka"]
        route = "ok" if msg.topic() == GOOD else "late"
    require(k["topic"] == RAW and source["metadata"]["trace_id"] == os.environ["LAB_PROJECT"]
            and source["data_origin"] == "synthetic" and source["metadata"]["is_synthetic"], "Foreign event")
    db.execute("INSERT INTO output VALUES (?,?,?,?,?,?)", (source["event_id"], route,
               k["partition"], k["offset"], seen, value.get("error_code")))
    if route == "ok":
        row = {"topic": GOOD, "partition": msg.partition(), "offset": msg.offset(),
               "key": msg.key().decode(), "payload": value}
        stream.write(json.dumps(row, separators=(",", ":")) + "\n")
