"""Run only in the fixed, isolated Compose acceptance project."""
import json
import os
import re
import sys
import time
from urllib.request import urlopen

import psycopg
from confluent_kafka import Consumer, TopicPartition
from changes import project, decode, URL


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def wait_for(fn, timeout=100):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if result := fn():
            return result
        time.sleep(.3)
    raise TimeoutError(fn.__name__)


def ready():
    try:
        info = json.load(urlopen(URL+"/status", timeout=4))
        return info["connector"]["state"] == "RUNNING" and len(info["tasks"]) == 1 and info["tasks"][0]["state"] == "RUNNING"
    except OSError:
        return False


def observe(conn, tag, topic, operations):
    def receive():
        return conn.execute("""SELECT topic,partition_id,offset_id,op,prior,current_value,
            round(extract(epoch FROM applied_at)*1000-source_ms,2) AS elapsed
            FROM cdc.history WHERE entity->>'source'=%s AND topic=%s AND op=ANY(%s)
            ORDER BY applied_at DESC LIMIT 1""", (tag, "hydro.cdc."+topic, list(operations))).fetchone()
    row = wait_for(receive)
    print(row[0],row[1],row[2],row[3],"source_to_projection_ms",row[6])
    return row


def verify_repeat(row):
    topic, partition, offset = row[:3]
    audit = Consumer({"bootstrap.servers":"kafka:9092", "group.id":"cdc-test-audit", "enable.auto.commit":False})
    try:
        audit.assign([TopicPartition(topic,partition,offset)])
        msg = audit.poll(12)
        check(msg and not msg.error() and msg.offset()==offset, "Exact coordinate unavailable")
        with psycopg.connect(host="postgres", dbname="hydraflow", user="hydra_projection",
                             password=os.environ["PROJECTION_PASSWORD"], autocommit=True) as conn:
            changed = project(conn,topic,partition,offset,decode(msg.key()),decode(msg.value()))
            check(not changed, "Duplicate was applied again")
    finally:
        audit.close()


def current(conn, tag, topic):
    values = conn.execute("""SELECT value,deleted FROM cdc.current_state
        WHERE entity->>'source'=%s AND topic=%s""", (tag,"hydro.cdc."+topic)).fetchall()
    check(len(values) == 1, "Expected one projection")
    return values[0]


def exercise(conn, stage, tag):
    if stage == "seed":
        conn.execute("INSERT INTO serving.source_config VALUES(%s,true,'Synthetic CDC fixture')",(tag,))
        return
    wait_for(ready,150)
    if stage == "changes":
        observe(conn,tag,"sources",("c","r"))
        conn.execute("INSERT INTO serving.station_config VALUES(%s,'test','Synthetic fixture',true)",(tag,))
        observe(conn,tag,"stations",("c",))
        conn.execute("UPDATE serving.station_config SET label='Renamed fixture' WHERE source=%s",(tag,))
        change = observe(conn,tag,"stations",("u",))
        check(change[4]["label"]=="Synthetic fixture" and change[5]["label"]=="Renamed fixture","Before/after missing")
        verify_repeat(change)
        check(current(conn,tag,"stations")[0]["label"] == "Renamed fixture","Wrong projection")
        # Unitless zero sentinels in a disposable, non-physical series. No hazard levels are inferred.
        conn.execute("""INSERT INTO serving.station_threshold
            (source,site,series_id,kind,unit,watch,elevated,high,source_reference,max_age_seconds)
            VALUES(%s,'test','fixture','synthetic','unitless',0,0,0,'synthetic:cdc-fixture',60)""",(tag,))
        observe(conn,tag,"thresholds",("c",))
        conn.execute("UPDATE serving.station_threshold SET max_age_seconds=90 WHERE source=%s",(tag,))
        change = observe(conn,tag,"thresholds",("u",))
        check(change[4]["max_age_seconds"] == 60 and current(conn,tag,"thresholds")[0]["max_age_seconds"] == 90,
              "Threshold change missing")
        print("duplicate ignored, before and after verified")
    elif stage == "recover":
        conn.execute("UPDATE serving.source_config SET enabled=false WHERE source=%s",(tag,))
        observe(conn,tag,"sources",("u",))
        check(current(conn,tag,"sources")[0]["enabled"] is False,"Post-restart change missing")
        for table, topic in [("station_threshold","thresholds"), ("station_config","stations"), ("source_config","sources")]:
            conn.execute(f"DELETE FROM serving.{table} WHERE source=%s",(tag,))
            observe(conn,tag,topic,("d",))
            observe(conn,tag,topic,("tombstone",))
            check(current(conn,tag,topic)==(None,True),"Deletion not retained")
            check(not conn.execute(f"SELECT 1 FROM serving.{table} WHERE source=%s",(tag,)).fetchone(),"Fixture still present")
        print("connector recovered, tombstones verified, fixture removed",tag)
    else:
        raise ValueError(stage)


if __name__ == "__main__":
    stage, tag = sys.argv[1:]
    check(os.environ["PROJECT"]=="hydraflow-cdctest" and re.fullmatch("synthetic-[0-9a-f]{32}",tag),
          "Requires dedicated acceptance project and fixture")
    with psycopg.connect(host="postgres", dbname="hydraflow", user="hydra_writer",
                         password=os.environ["WRITER_PASSWORD"], autocommit=True) as db:
        exercise(db,stage,tag)
