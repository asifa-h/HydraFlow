"""Read configuration WAL only. Never update a published relation from this consumer."""
import json
import os
import time
from urllib.request import Request, urlopen

from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
import psycopg
from psycopg.types.json import Jsonb

URL = "http://connect:8083/connectors/hydra-config"
MAPPING = {"station_config":"stations", "station_threshold":"thresholds", "source_config":"sources"}
TOPICS = ["hydro.cdc." + name for name in MAPPING.values()]


def configure():
    admin = AdminClient({"bootstrap.servers":"kafka:9092"})
    existing = admin.list_topics(timeout=15).topics
    missing = [NewTopic(topic, 3, 1) for topic in TOPICS if topic not in existing]
    if missing:
        for future in admin.create_topics(missing).values():
            future.result(30)
    config = {"connector.class":"io.debezium.connector.postgresql.PostgresConnector",
              "tasks.max":"1", "database.hostname":"postgres", "database.port":"5432",
              "database.user":"hydra_capture", "database.password":"${env:HYDRA_CDC_PASSWORD}",
              "database.dbname":"hydraflow", "plugin.name":"pgoutput", "slot.name":"hydra_config_v1",
              "publication.name":"hydra_config", "publication.autocreate.mode":"disabled",
              "slot.drop.on.stop":"false", "snapshot.mode":"initial", "topic.prefix":"hydro",
              "table.include.list":",".join("serving."+k for k in MAPPING),
              "transforms":",".join(MAPPING.values()), "tombstones.on.delete":"true",
              "heartbeat.interval.ms":"10000", "topic.creation.default.replication.factor":"1",
              "topic.creation.default.partitions":"3"}
    for table, name in MAPPING.items():
        prefix = "transforms." + name
        config[prefix+".type"] = "org.apache.kafka.connect.transforms.RegexRouter"
        config[prefix+".regex"] = "^hydro[.]serving[.]" + table + "$"
        config[prefix+".replacement"] = "hydro.cdc." + name
    req = Request(URL+"/config", method="PUT", data=json.dumps(config).encode(),
                  headers={"Content-Type":"application/json"})
    with urlopen(req, timeout=45) as response:
        print("Configuration accepted", response.status)


def decode(body):
    if body is None:
        return None
    data = json.loads(body)
    return data.get("payload", data)


def project(conn, topic, partition, offset, key, value):
    op = value["op"] if value else "tombstone"
    if topic not in TOPICS or not key or op not in ("r","c","u","d","tombstone"):
        raise ValueError("Unexpected CDC contract")
    source = value["source"] if value else {}
    if value and ("hydro.cdc."+MAPPING[source["table"]] != topic or source["schema"] != "serving"):
        raise ValueError("CDC source mismatch")
    prior = value.get("before") if value else None
    current = value.get("after") if value else None
    lsn = source.get("lsn")
    if value and (lsn is None or (op != "d" and current is None)):
        raise ValueError("CDC event missing required fields")
    with conn.transaction():
        inserted = conn.execute("""INSERT INTO cdc.history(topic,partition_id,offset_id,entity,op,prior,
                current_value,lsn,source_ms) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT DO NOTHING RETURNING 1""",
            (topic,partition,offset,Jsonb(key),op,Jsonb(prior) if prior else None,
             Jsonb(current) if current else None,lsn,source.get("ts_ms"))).fetchone()
        if not inserted or not value:
            return False
        changed = conn.execute("""INSERT INTO cdc.current_state(topic,entity,value,lsn,deleted)
            VALUES(%s,%s,%s,%s,%s) ON CONFLICT(topic,entity) DO UPDATE SET
            value=excluded.value,lsn=excluded.lsn,deleted=excluded.deleted
            WHERE excluded.lsn>=cdc.current_state.lsn""",
            (topic,Jsonb(key),Jsonb(current) if current else None,lsn,op=="d"))
        return changed.rowcount == 1


def main():
    configure()
    consumer = Consumer({"bootstrap.servers":"kafka:9092", "group.id":"hydraflow-config-v1",
                         "enable.auto.commit":False, "auto.offset.reset":"earliest"})
    consumer.subscribe(TOPICS)
    next_beat = 0
    try:
        with psycopg.connect(host="postgres", dbname="hydraflow", user="hydra_projection",
                password=os.environ["PROJECTION_PASSWORD"], autocommit=True) as conn:
            while True:
                if time.monotonic() >= next_beat:
                    conn.execute("""INSERT INTO cdc.heartbeat(seen) VALUES(clock_timestamp())
                                    ON CONFLICT(id) DO UPDATE SET seen=excluded.seen""")
                    next_beat = time.monotonic()+10
                msg = consumer.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                changed = project(conn, msg.topic(), msg.partition(), msg.offset(), decode(msg.key()), decode(msg.value()))
                consumer.commit(message=msg, asynchronous=False)
                print(msg.topic(), msg.partition(), msg.offset(), "applied" if changed else "retained")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
