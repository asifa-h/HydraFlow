"""Replay a frozen selection of revisions on a separate Kafka namespace."""
import json
import os
import time
import uuid

import psycopg
from psycopg.rows import dict_row
from confluent_kafka import Producer


def connect():
    return psycopg.connect(host="postgres", dbname="hydraflow", user="hydra_replay",
                           password=os.environ["REPLAY_PASSWORD"], row_factory=dict_row, connect_timeout=5)


def audit(conn, sid, generation, action):
    conn.execute("INSERT INTO replay.audit(session_id,generation,action) VALUES (%s,%s,%s)", (sid,generation,action))


def create(conn, source, site, kind, start, end, speed):
    if start.tzinfo is None or end.tzinfo is None or start > end or speed not in (1,10,60,120):
        raise ValueError("Replay requires an ordered timezone-aware range and a supported speed")
    sid = uuid.uuid4()
    conn.execute("""INSERT INTO replay.session(id,source,site,kind,from_time,to_time,speed,status)
        VALUES (%s,%s,%s,%s,%s,%s,%s,'ready')""", (sid,source,site,kind,start,end,speed))
    # Freeze the latest stored revision once. Reset repeats this exact selection.
    conn.execute("""INSERT INTO replay.item(session_id,seq,event_time,record_key,payload)
        WITH chosen AS (SELECT DISTINCT ON(logical_id) event_time,event_id,payload FROM serving.observation
        WHERE source=%s AND site=%s AND kind=%s AND origin IN ('reanalysis','observed')
          AND event_time BETWEEN %s AND %s ORDER BY logical_id,received DESC,event_id DESC),
        bounded AS (SELECT * FROM chosen ORDER BY event_time,event_id LIMIT 100001)
        SELECT %s,row_number() OVER(ORDER BY event_time,event_id)-1,event_time,payload->>'record_key',payload FROM bounded""",
        (source,site,kind,start,end,sid))
    stats = conn.execute("SELECT count(*) n,min(event_time) first FROM replay.item WHERE session_id=%s",(sid,)).fetchone()
    if not 1 <= stats["n"] <= 100000:
        raise ValueError("Choose a range containing 1 to 100000 stored measurements")
    conn.execute("UPDATE replay.session SET total=%s,anchor_event=%s WHERE id=%s", (stats["n"],stats["first"],sid))
    audit(conn,sid,1,"create")
    return sid


def virtual_time(session, now):
    if session["status"] != "running":
        return session["anchor_event"]
    return session["anchor_event"] + (now - session["anchor_wall"]) * session["speed"]


def change(conn, sid, action):
    s = conn.execute("SELECT *,clock_timestamp() wall FROM replay.session WHERE id=%s FOR UPDATE",(sid,)).fetchone()
    if not s:
        raise KeyError(str(sid))
    allowed = {"start":("ready",),"pause":("running",),"resume":("paused",),"stop":("running","paused","ready"),
               "reset":("stopped","completed","failed","paused")}
    if action in ("start","resume") and not conn.execute(
        "SELECT 1 FROM replay.heartbeat WHERE worker='kafka' AND seen>now()-interval '20 seconds'").fetchone():
        raise ValueError("The replay worker is offline")
    if action not in allowed or s["status"] not in allowed[action]:
        raise ValueError("Action unavailable while session is "+s["status"])
    generation = s["generation"]
    if action == "reset":
        generation += 1
        conn.execute("""UPDATE replay.session SET generation=%s,next_seq=0,error=NULL,status='ready',anchor_wall=NULL,
            anchor_event=(SELECT min(event_time) FROM replay.item WHERE session_id=%s) WHERE id=%s""",(generation,sid,sid))
    else:
        status={"start":"running","resume":"running","pause":"paused","stop":"stopped"}[action]
        conn.execute("UPDATE replay.session SET status=%s,anchor_event=%s,anchor_wall=%s WHERE id=%s",
                     (status,virtual_time(s,s["wall"]),s["wall"],sid))
    audit(conn,sid,generation,action)


def publish_next(conn, producer):
    # Acknowledgement precedes cursor advancement. A crash in between can repeat this revision.
    s = conn.execute("""SELECT s.*,i.seq,i.event_time,i.record_key,i.payload,clock_timestamp() wall
        FROM replay.session s JOIN replay.item i ON i.session_id=s.id AND i.seq=s.next_seq
        WHERE s.status='running' AND i.event_time<=s.anchor_event+(clock_timestamp()-s.anchor_wall)*s.speed
        ORDER BY s.anchor_wall,i.seq LIMIT 1 FOR UPDATE OF s SKIP LOCKED""").fetchone()
    if s is None:
        return False
    event = s["payload"]
    meta = event["metadata"]
    meta["original_kafka"] = meta.get("kafka")
    meta["replay"] = {"session_id": str(s["id"]), "generation":s["generation"],"sequence":s["seq"],
                      "dispatched_at":s["wall"].isoformat(), "speed":s["speed"]}
    errors = []
    def delivered(err, _):
        if err is not None:
            errors.append(str(err))
    producer.produce("hydro.replay.events", key=s["record_key"], value=json.dumps(event).encode(), on_delivery=delivered)
    if producer.flush(12) or errors:
        raise RuntimeError("Replay broker acknowledgement failed: " + str(errors))
    done=s["next_seq"]+1 == s["total"]
    conn.execute("UPDATE replay.session SET next_seq=next_seq+1,status=%s WHERE id=%s",
                 ("completed" if done else "running",s["id"]))
    if done:
        audit(conn,s["id"],s["generation"],"completed")
    return True


def pause_running():
    with connect() as conn:
        sessions = conn.execute("SELECT id FROM replay.session WHERE status='running' FOR UPDATE").fetchall()
        for s in sessions:
            change(conn,s["id"],"pause")


def worker():
    producer = Producer({"bootstrap.servers":"kafka:9092","enable.idempotence":True,"acks":"all","message.timeout.ms":10000})
    with connect() as conn:
        next_heartbeat = 0.0
        while True:
            with conn.transaction():
                if time.monotonic() >= next_heartbeat:
                    conn.execute("""INSERT INTO replay.heartbeat VALUES ('kafka',clock_timestamp())
                        ON CONFLICT(worker) DO UPDATE SET seen=excluded.seen""")
                    next_heartbeat = time.monotonic()+5
                sent=publish_next(conn,producer)
            if not sent:
                time.sleep(0.25)


if __name__ == "__main__":
    worker()
