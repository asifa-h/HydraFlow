"""Trace two hours of genuine Chennai reanalysis through the isolated replay job."""
import json
import os
import time
import uuid
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from confluent_kafka import Consumer, TopicPartition

BASE = "http://127.0.0.1:8000/api/v1"


def api(path, body=None, authorized=True):
    headers = {"Content-Type":"application/json"}
    if authorized:
        headers["Authorization"] = "Bearer "+os.environ["OPERATOR_TOKEN"]
    data = None if body is None else json.dumps(body).encode()
    with urlopen(Request(BASE+path,data=data,headers=headers),timeout=10) as r:
        return json.load(r)


def wait_for(check, seconds=60):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        if check():
            return
        time.sleep(0.3)
    raise AssertionError("Timed out waiting for replay transition")


def watermarks(c, topic):
    info=c.list_topics(topic,timeout=8).topics[topic]
    assert info.error is None
    return [c.get_watermark_offsets(TopicPartition(topic,p),timeout=8)[1] for p in sorted(info.partitions)]


def main():
    settings=dict(source="open-meteo-history",site="chennai",kind="precipitation",start="2015-12-01T00:00:00Z",
                  end="2015-12-01T01:00:00Z",speed=120)
    try:
        api("/replay",settings,False)
        raise AssertionError("Unauthenticated replay unexpectedly succeeded")
    except HTTPError as error:
        assert error.code == 403
    c=Consumer({"bootstrap.servers":"kafka:9092","group.id":"hydraflow-experiment-"+uuid.uuid4().hex,"enable.auto.commit":False})
    try:
        topic="hydro.replay.validated"
        before=watermarks(c,"hydro.environment.validated")
        start=watermarks(c,topic)
        c.assign([TopicPartition(topic,p,off) for p,off in enumerate(start)])
        sid=api("/replay",settings)["id"]
        path="/replay/"+sid
        def session():
            return next(r for r in api("/replay") if r["id"]==sid)
        api(path+"/start",{})
        wait_for(lambda:session()["next_seq"]==1)
        api(path+"/pause",{})
        assert session()["status"]=="paused"
        api(path+"/resume",{})
        wait_for(lambda:session()["status"]=="completed")
        records=[]
        def received():
            msg=c.poll(0.5)
            if msg:
                assert not msg.error()
                event=json.loads(msg.value())
                if event["metadata"]["replay"]["session_id"]==sid:
                    records.append(event)
            return len(records)>=2
        wait_for(received,30)
        assert [e["metadata"]["replay"]["sequence"] for e in records]==[0,1]
        assert [e["event_time"] for e in records]==[settings["start"],settings["end"]]
        assert all(e["metadata"]["original_kafka"]["topic"]=="hydro.rainfall.raw" for e in records)
        assert watermarks(c,"hydro.environment.validated")==before
        api(path+"/reset",{})
        assert session()["generation"]==2 and session()["next_seq"]==0
        api(path+"/stop",{})
        print(json.dumps({"session":sid,"isolated_records":len(records),"live_offsets_unchanged":True,
                          "original_event_times":[e["event_time"] for e in records],"status":"passed"}))
    finally:
        c.close()


if __name__=="__main__":
    main()
