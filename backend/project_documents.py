"""Project small operational documents into a queryable table independently of archival."""
import json
import os
import psycopg
from psycopg.types.json import Jsonb
from confluent_kafka import Consumer, KafkaException

TOPICS = ["hydro.official-alerts.raw", "hydro.station-metadata", "hydro.dead-letter", "hydro.late-events"]


def main():
    consumer = Consumer({"bootstrap.servers":"kafka:9092", "group.id":"hydraflow-document-serving-v1",
                         "auto.offset.reset":"earliest", "enable.auto.commit":False})
    consumer.subscribe(TOPICS)
    try:
        with psycopg.connect(host="postgres", dbname="hydraflow", user="hydra_writer",
                             password=os.environ["WRITER_PASSWORD"], connect_timeout=5) as conn:
            while True:
                batch = consumer.consume(100, timeout=2)
                if not batch:
                    continue
                with conn.transaction():
                    for msg in batch:
                        if msg.error():
                            raise KafkaException(msg.error())
                        data = json.loads(msg.value())
                        key = msg.key().decode() if msg.key() else None
                        conn.execute("""INSERT INTO serving.kafka_document(topic,partition_id,offset_id,source,record_key,event_id,payload)
                            VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                            (msg.topic(),msg.partition(),msg.offset(),data.get("source"),key,data.get("event_id"),Jsonb(data)))
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
