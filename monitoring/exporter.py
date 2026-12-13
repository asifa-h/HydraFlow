"""Read-only scrapes for HydraFlow's local monitoring profile."""
import json
import os
import time
from collections import Counter
from pathlib import Path
from urllib.request import urlopen

import psycopg
from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from prometheus_client import CollectorRegistry, Gauge, generate_latest
from prometheus_client.exposition import CONTENT_TYPE_LATEST

from backend.project_documents import TOPICS as DOCUMENT_TOPICS
from lakehouse.archive import TOPICS as ARCHIVE_TOPICS

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
FLINK = "http://jobmanager:8081"
LIVE_JOB = "HydraFlow environmental validation"
REPLAY_JOB = "HydraFlow isolated historical replay"
GROUPS = {
    "hydraflow-validation-v1": [t for t in ARCHIVE_TOPICS if t.endswith(".raw") and t not in DOCUMENT_TOPICS],
    "hydraflow-archive-v1": ARCHIVE_TOPICS,
    "hydraflow-document-serving-v1": DOCUMENT_TOPICS,
}
broker = AdminClient({"bootstrap.servers": "kafka:9092", "allow.auto.create.topics": False})


def gauge(registry, name, help_text, *labels):
    return Gauge("hydraflow_" + name, help_text, labels, registry=registry)


def kafka(registry):
    metadata = broker.list_topics(timeout=4).topics
    if not set(ARCHIVE_TOPICS).issubset(metadata):
        raise RuntimeError("Required HydraFlow topics are missing")
    partitions = [TopicPartition(name, index) for name in ARCHIVE_TOPICS
                  for index in metadata[name].partitions]
    end_requests = broker.list_offsets({p: OffsetSpec.latest() for p in partitions}, request_timeout=4)
    start_requests = broker.list_offsets({p: OffsetSpec.earliest() for p in partitions}, request_timeout=4)
    end = {p: future.result().offset for p, future in end_requests.items()}
    start = {p: future.result().offset for p, future in start_requests.items()}
    high = gauge(registry, "kafka_end_offset", "Next offset on a live Kafka partition.", "topic", "partition")
    lag = gauge(registry, "kafka_lag", "Retained offsets following the consumer commit.", "group", "topic")
    uncommitted = gauge(registry, "kafka_uncommitted_partitions",
                        "Partitions without a stored consumer position.", "group", "topic")
    expired = gauge(registry, "kafka_expired_offsets",
                    "Committed positions behind the log start, measured in offsets.", "group", "topic")
    for p, offset in end.items():
        high.labels(p.topic, str(p.partition)).set(offset)
    for group, topics in GROUPS.items():
        request = ConsumerGroupTopicPartitions(group)
        result = broker.list_consumer_group_offsets([request], request_timeout=4)[group].result()
        if any(p.error for p in result.topic_partitions):
            raise RuntimeError("Unable to read consumer positions")
        commits = {p: p.offset for p in result.topic_partitions if p.offset >= 0}
        for topic in topics:
            parts = [p for p in partitions if p.topic == topic]
            missing = sum(p not in commits for p in parts)
            # All monitored consumers start at the earliest retained record on first use.
            pending = sum(max(0, end[p] - max(start[p], commits.get(p, start[p]))) for p in parts)
            lost = sum(max(0, start[p] - commits.get(p, start[p])) for p in parts)
            lag.labels(group, topic).set(pending)
            uncommitted.labels(group, topic).set(missing)
            expired.labels(group, topic).set(lost)


def fetch_json(url):
    with urlopen(url, timeout=3) as response:
        return json.load(response)


def flink(registry):
    jobs = fetch_json(FLINK + "/jobs/overview")["jobs"]
    status = gauge(registry, "flink_running", "Exactly one job in RUNNING state.", "stream")
    duration = gauge(registry, "flink_checkpoint_seconds", "Latest successful checkpoint duration.", "stream")
    completed = gauge(registry, "flink_checkpoint_timestamp_seconds", "Latest checkpoint acknowledgement.", "stream")
    failures = gauge(registry, "flink_checkpoint_failures", "Failed checkpoints during this job lifetime.", "stream")
    for name, stream in [(LIVE_JOB, "live"), (REPLAY_JOB, "replay")]:
        active = [j for j in jobs if j["name"] == name and j["state"] == "RUNNING"]
        if stream == "replay" and not active and not Path("/spool/monitoring/replay-enabled").exists():
            continue
        status.labels(stream).set(len(active) == 1)
        if len(active) != 1:
            continue
        checkpoints = fetch_json(f"{FLINK}/jobs/{active[0]['jid']}/checkpoints")
        failures.labels(stream).set(checkpoints["counts"]["failed"])
        latest = checkpoints["latest"].get("completed")
        if latest:
            duration.labels(stream).set(latest["end_to_end_duration"] / 1000)
            completed.labels(stream).set(latest["latest_ack_timestamp"] / 1000)


def database(registry):
    with psycopg.connect(host="postgres", dbname="hydraflow", user="hydra_reader",
                         password=os.environ["READER_PASSWORD"], connect_timeout=3,
                         options="-c statement_timeout=4000 -c default_transaction_read_only=on") as conn:
        revisions = gauge(registry, "revisions", "Published revisions.", "source", "origin")
        received = gauge(registry, "received_timestamp_seconds", "Most recent published ingestion.", "source", "origin")
        observed = gauge(registry, "observed_timestamp_seconds", "Most recent observation valid time.", "source")
        validation = gauge(registry, "validation_delay_seconds", "Mean receipt-to-validation delay for timed rows.",
                           "source", "origin")
        for source, origin, count, last, valid, delay in conn.execute("""
                SELECT source, origin, count(*), extract(epoch FROM max(received)),
                       extract(epoch FROM max(event_time)),
                       avg(extract(epoch FROM (payload #>> '{metadata,validated_at}')::timestamptz - received))
                FROM serving.observation GROUP BY source,origin"""):
            revisions.labels(source, origin).set(count)
            received.labels(source, origin).set(last)
            if origin == "observed":
                observed.labels(source).set(valid)
            if delay is not None:
                validation.labels(source, origin).set(delay)
        documents = gauge(registry, "archived_exceptions", "Distinct quarantined records in serving.", "topic")
        for topic, count in conn.execute("""
                SELECT t.topic, count(d.offset_id) FROM (VALUES ('hydro.dead-letter'),('hydro.late-events')) t(topic)
                LEFT JOIN serving.kafka_document d USING (topic) GROUP BY t.topic"""):
            documents.labels(topic).set(count)
        receipt = conn.execute("""
            SELECT extract(epoch FROM finished), elapsed_seconds, new_revisions
            FROM serving.batch_run ORDER BY finished DESC LIMIT 1""").fetchone()
        if receipt:
            gauge(registry, "batch_timestamp_seconds", "Latest successful Spark publication.").set(receipt[0])
            if receipt[1] is not None:
                gauge(registry, "batch_elapsed_seconds", "Spark start to receipt preparation.").set(receipt[1])
                gauge(registry, "batch_new_revisions", "Revisions added in the last Spark publication.").set(receipt[2])
        timed = conn.execute("""
            SELECT max_publish_delay_seconds FROM serving.batch_run
            WHERE max_publish_delay_seconds IS NOT NULL ORDER BY finished DESC LIMIT 1""").fetchone()
        if timed:
            gauge(registry, "publish_delay_seconds", "Maximum real receipt-to-insert delay in the last timed nonempty batch.").set(timed[0])
        size = conn.execute("SELECT pg_database_size(current_database())").fetchone()[0]
        gauge(registry, "postgres_bytes", "HydraFlow PostgreSQL database size.").set(size)


def sources(registry):
    failures = Counter()
    runs = Counter()
    latest = {}
    for path in Path("/spool/manifests").glob("*.json"):
        run = json.loads(path.read_bytes())
        if "finished" not in run or not run.get("source"):
            continue
        source = run["source"]
        runs[source, run["status"]] += 1
        if "last_http_seconds" in run:
            failures[source] += int(run.get("http_failed", False))
            if source not in latest or run["finished"] > latest[source]["finished"]:
                latest[source] = run
    count = gauge(registry, "source_runs", "Finished run manifests by outcome.", "source", "status")
    failed = gauge(registry, "http_failures", "Runs with a final HTTP failure since timing was enabled.", "source")
    seconds = gauge(registry, "http_seconds", "Last page fetch duration including retries.", "source")
    for labels, total in runs.items():
        count.labels(*labels).set(total)
    for source, run in latest.items():
        failed.labels(source).set(failures[source])
        seconds.labels(source).set(run["last_http_seconds"])


def resources(registry):
    try:
        sample = json.loads(Path("/spool/monitoring/resources.json").read_bytes())
    except FileNotFoundError as error:
        raise HTTPException(503, "Waiting for the first host sample") from error
    if time.time() - sample["timestamp"] > 120:
        raise HTTPException(503, "Resource collection is stale")
    cpu = gauge(registry, "container_cpu_percent", "Compose CPU usage as a percent of one core.", "service")
    memory = gauge(registry, "container_memory_bytes", "Container memory usage from Compose.", "service")
    for item in sample["containers"]:
        cpu.labels(item["service"]).set(item["cpu"])
        memory.labels(item["service"]).set(item["bytes"])
    gauge(registry, "airflow_failed_tasks", "Task instances currently failed for the materialization DAG.").set(sample["failed"])
    gauge(registry, "airflow_successful_tasks", "Successful task instances for the materialization DAG.").set(sample["success"])
    gauge(registry, "warehouse_bytes", "Total object bytes in the HydraFlow bucket.").set(sample["storage"])
    gauge(registry, "sample_timestamp_seconds", "Time of the last host resource sample.").set(sample["timestamp"])


def api(registry):
    if fetch_json("http://api:8000/api/v1/health/ready")["status"] != "ready":
        raise HTTPException(503, "Serving API is unavailable")
    gauge(registry, "api_ready", "HydraFlow API readiness probe succeeded.").set(1)


COLLECTORS = {"database": database, "kafka": kafka, "flink": flink, "sources": sources,
              "resources": resources, "api": api}


@app.get("/metrics/{component}")
def metrics(component: str):
    if component not in COLLECTORS:
        raise HTTPException(404)
    registry = CollectorRegistry()
    COLLECTORS[component](registry)
    return Response(generate_latest(registry), headers={"Content-Type": CONTENT_TYPE_LATEST})
