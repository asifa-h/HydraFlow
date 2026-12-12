import json
import os
import re
import shutil
import sys
import threading
import queue
import time
import traceback
import uuid
from urllib.request import Request, urlopen

import boto3
import psycopg
from botocore.config import Config
from botocore.exceptions import EndpointConnectionError
from confluent_kafka import Consumer, TopicPartition, KafkaException, KafkaError

from workload import (BAD, BROKER, GOOD, JM, LATE, PARTS, RAW, ROOT, init, ledger,
                      produce, reconcile, record, require, save, utc)


def flink(path):
    return json.load(urlopen(JM + path, timeout=4))


def reader(group):
    return Consumer({**BROKER, "group.id": group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})


def offsets(monitor, raw):
    # A fresh KRaft cluster elects its group coordinator after creating __consumer_offsets.
    for attempt in range(12):
        try:
            positions = monitor.committed(raw, timeout=4)
            require(all(p.error is None for p in positions), "Offset lookup error")
            return sum(max(0, p.offset) for p in positions)
        except KafkaException as error:
            if attempt == 11 or error.args[0].code() not in (
                KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                KafkaError.COORDINATOR_NOT_AVAILABLE, KafkaError._TIMED_OUT):
                raise
            time.sleep(1)


def measure(c, db, result, stop):
    for _ in range(60):
        jobs = flink("/jobs/overview")["jobs"]
        if len(jobs) == 1 and jobs[0]["state"] == "RUNNING":
            break
        time.sleep(1)
    else:
        raise TimeoutError("No active job")
    job = "/jobs/" + jobs[0]["jid"]
    result["job"] = jobs[0]["jid"]
    before = flink(job + "/checkpoints")
    initial = before["counts"].get("completed", 0)
    read = reader("hydraflow-lab-audit")
    monitor = reader("hydraflow-validation-v1")
    parts = [TopicPartition(t, i, 0) for t in [GOOD, BAD, LATE] for i in PARTS]
    read.assign(parts)
    raw = [TopicPartition(RAW, p) for p in PARTS]
    require(offsets(monitor, raw) == 0, "Requires an empty input group")
    delivered = queue.SimpleQueue()
    start = time.time()
    result.update(start=start, samples=[], peak_committed_lag=0)
    worker = threading.Thread(target=produce, args=(c, start, delivered, stop), daemon=True)
    worker.start()
    finished = requested = False
    next_sample = last_seen = start
    counters = {"ok": 0, "dlq": 0, "late": 0}
    acks = 0
    try:
        with open("/tmp/validated.jsonl", "w") as out:
            while True:
                messages = read.consume(256, timeout=0.035)
                while not delivered.empty():
                    row = delivered.get_nowait()
                    if row is None:
                        finished = True
                        result["producer_end"] = time.time()
                    elif isinstance(row, str):
                        raise RuntimeError(row)
                    else:
                        db.execute("INSERT INTO ack VALUES (?,?,?,?,?,?,?,?)", row)
                        acks += 1
                for msg in messages:
                    record(db, msg, out)
                    counters[{GOOD: "ok", BAD: "dlq", LATE: "late"}[msg.topic()]] += 1
                now = time.time()
                if messages:
                    last_seen = now
                if now < next_sample:
                    continue
                next_sample = now + 1
                db.commit()
                details = flink(job)
                state = details["state"]
                active = state == "RUNNING" and all(vertex["status"] == "RUNNING" for vertex in details["vertices"])
                cp = flink(job + "/checkpoints")
                done = cp["latest"].get("completed") or {}
                restored = cp["latest"].get("restored") or {}
                committed = offsets(monitor, raw)
                high = sum(monitor.get_watermark_offsets(p, timeout=5)[1] for p in raw)
                lag = high - committed
                result["peak_committed_lag"] = max(lag, result["peak_committed_lag"])
                sample = dict(seconds=round(now-start, 3), state=state, active=active, ack=acks, high=high, lag=lag,
                              completed=done.get("id"), restored=restored.get("id"), **counters)
                samples = result["samples"]
                samples.append(sample)
                save("progress.json", sample)
                require(state not in ("FAILED", "CANCELED", "FINISHED"), "Flink job stopped")
                require(now-start < 130+c["count"]/c["rate"], "Drain timeout")
                if c["fail_after"] and not requested and now-start >= c["fail_after"]:
                    if (active and not finished and cp["counts"]["completed"] > initial and committed > 0
                            and len(samples) >= 2 and counters["ok"] > samples[-2]["ok"]):
                        result["baseline_checkpoint"] = done["id"]
                        result["baseline_lag"] = lag
                        requested = True
                        (ROOT / "ready").touch()
                    require(not finished, "No active checkpointed baseline before failure")
                if requested and "injected" not in result and (ROOT / "inject").exists():
                    result["injected"] = (ROOT / "inject").stat().st_mtime
                if "injected" in result:
                    if state != "RUNNING":
                        result.setdefault("interruption_seen", now)
                    if restored and active and restored["id"] >= result["baseline_checkpoint"]:
                        if "running_at" not in result:
                            result.update(running_at=now, restored=restored["id"], resume_count=counters["ok"],
                                          recovery_s=round(now-result["injected"], 3))
                        if done.get("id", 0) > restored["id"] and counters["ok"] > result["resume_count"]:
                            result.setdefault("recovered_checkpoint", done["id"])
                        if (counters["ok"] > result["resume_count"] and "drain_s" not in result
                                and not db.execute("""SELECT 1 FROM expected e WHERE e.sent<=?
                                    AND NOT EXISTS (SELECT 1 FROM output r WHERE r.id=e.id AND r.route=e.route)
                                    LIMIT 1""", (result["running_at"],)).fetchone()):
                            result["drain_s"] = round(now-result["running_at"], 3)
                if finished and lag == 0 and committed == acks and done.get("trigger_timestamp", 0)/1000 >= result["producer_end"] and now-last_seen > 1:
                    positions = read.position(parts)
                    if all(max(0, p.offset) == read.get_watermark_offsets(p, timeout=5)[1] for p in positions):
                        break
        result.update(finish=last_seen+0.000001, consumed_offsets=committed, final_committed_lag=lag,
                      failed_checkpoints=cp["counts"]["failed"] - before["counts"]["failed"],
                      checkpoint_ms=done["end_to_end_duration"], completed=done["id"],
                      failure_detail=(cp["latest"].get("failed") or {}).get("failure_message"),
                      producer_per_s=round(acks/(result["producer_end"]-start), 3))
        reconcile(db, result)
        require(acks == c["count"] == committed, "Unacknowledged messages or uncommitted input")
        if c["fail_after"]:
            require("recovered_checkpoint" in result and "drain_s" in result, "Incomplete worker recovery")
            require("interruption_seen" in result, "Did not observe interruption")
            require(db.execute("SELECT 1 FROM first_seen WHERE sent>? AND seen<? LIMIT 1",
                               (result["running_at"], result["producer_end"])).fetchone(), "No new traffic processed after recovery")
            result["acks_while_down"] = db.execute("SELECT count(*) FROM ack WHERE acked BETWEEN ? AND ?",
                (result["interruption_seen"], result["running_at"])).fetchone()[0]
            require(result["acks_while_down"] > 0 and result["producer_end"] > result["running_at"],
                    "Producer did not span outage")
    finally:
        stop.set()
        worker.join(3)
        read.close()
        monitor.close()


def stream(c):
    result = dict(status="failed", experiment=c["project"], config=c, started=utc())
    db = ledger("/tmp/audit.sqlite")
    try:
        measure(c, db, result, threading.Event())
        result["status"] = "passed"
    except Exception:
        result["error"] = traceback.format_exc()
    finally:
        db.commit()
        db.close()
        shutil.copyfile("/tmp/audit.sqlite", ROOT / "ledger.sqlite")
        save("stream.json", result)


def storage():
    return boto3.client("s3", endpoint_url="http://minio:9000", region_name="us-east-1",
                        config=Config(connect_timeout=3, retries={"max_attempts": 0}))


def dbconnect():
    return psycopg.connect(host="postgres", dbname="hydraflow", user="hydra_reader",
                           password=os.environ["READER_PASSWORD"], connect_timeout=4)


def outage(service, offline):
    require(service in ("postgres", "minio"), "Unknown service")
    try:
        if service == "postgres":
            with dbconnect() as conn:
                conn.execute("SELECT count(*) FROM serving.observation").fetchone()
        else:
            storage().list_objects_v2(Bucket="hydraflow", MaxKeys=1)
    except (psycopg.OperationalError, EndpointConnectionError) as error:
        require(offline, "Service did not recover")
        outcome = type(error).__name__
    else:
        require(not offline, "Expected unavailability")
        outcome = "ready"
    save(f"{service}-{'offline' if offline else 'online'}.json", dict(utc=utc(), observed=outcome))


def finalize():
    import sqlite3
    s3 = storage()
    objects = size = 0
    with open("/tmp/validated.jsonl", "rb") as data:
        while rows := data.readlines(4194304):
            body = b"".join(rows)
            s3.put_object(Bucket="hydraflow", Key=f"bronze/kafka/{GOOD}/lab/{objects:07}.json", Body=body)
            objects += 1
            size += len(body)
    run = str(uuid.uuid4())
    req = Request("http://batch:8090/materialize", data=json.dumps({"run_id": run}).encode(),
                  headers={"Content-Type": "application/json"})
    require(json.load(urlopen(req, timeout=930))["status"] == "completed", "Spark publish")
    db = sqlite3.connect("/tmp/audit.sqlite")
    db.execute("CREATE TABLE final(id TEXT PRIMARY KEY)")
    with dbconnect() as conn:
        with conn.cursor(name="reconciliation") as rows:
            rows.execute("SELECT event_id,origin,payload->'metadata'->>'trace_id' FROM serving.observation")
            for eid, origin, trace in rows:
                require(origin == "synthetic" and trace == os.environ["LAB_PROJECT"], "Foreign serving row")
                db.execute("INSERT INTO final VALUES (?)", (eid,))
        receipt = conn.execute("SELECT observations,silver_snapshot,gold_snapshot,elapsed_seconds FROM serving.batch_run WHERE id=%s", (run,)).fetchone()
    want = "SELECT id FROM expected WHERE route='ok'"
    got = "SELECT id FROM final"
    missing, extra = [db.execute(f"SELECT count(*) FROM ({a} EXCEPT {b})").fetchone()[0]
                      for a, b in [(want, got), (got, want)]]
    report = dict(run=run, observations=receipt[0], silver=str(receipt[1]), gold=str(receipt[2]),
                  spark_seconds=float(receipt[3]), objects=objects, archive_bytes=size,
                  missing=missing, unexpected=extra, status="failed")
    if not missing and not extra and receipt[0] == db.execute("SELECT count(*) FROM final").fetchone()[0]:
        report["status"] = "passed"
    save("final.json", report)
    print(report)
    require(report["status"] == "passed", "Final identities differ")


def rebalance():
    first = reader("lab-rebalance")
    second = reader("lab-rebalance")
    try:
        first.subscribe([RAW])
        message = first.poll(15)
        require(message and not message.error(), "No record before rebalance")
        first.commit(message=message, asynchronous=False)
        second.subscribe([RAW])
        end = time.time()+35
        while time.time() < end:
            first.poll(.1)
            second.poll(.1)
            if first.assignment() and second.assignment() and len(first.assignment())+len(second.assignment()) == 3:
                break
        require(len(first.assignment()) in (1, 2) and len(second.assignment()) in (1, 2), "No split ownership")
        split = [len(first.assignment()), len(second.assignment())]
        first.close()
        first = None
        end = time.time()+25
        while time.time() < end and len(second.assignment()) != 3:
            second.poll(.2)
        require(len(second.assignment()) == 3, "Partitions not taken over")
        offset = second.committed([TopicPartition(RAW, message.partition())], timeout=5)[0].offset
        require(offset == message.offset()+1, "Lost committed offset")
        save("rebalance.json", dict(utc=utc(), split=split, recovered=3, committed=offset))
    finally:
        if first is not None:
            first.close()
        second.close()


if __name__ == "__main__":
    config = json.loads((ROOT / "config.json").read_text())
    require(re.fullmatch("hydraflow-lab[a-f0-9]{10}", config["project"])
            and os.environ["LAB_PROJECT"] == config["project"], "Use the dedicated local lab")
    command = sys.argv[1]
    if command in ("online", "offline"):
        outage(sys.argv[2], command == "offline")
    else:
        {"init": init, "stream": lambda: stream(config), "finalize": finalize, "rebalance": rebalance}[command]()
