"""Known partition assignments, fixed internal brokers and test-only synthetic messages."""
import json
import re
import sys
import time
from confluent_kafka import Producer, Consumer, TopicPartition, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

stage, run = sys.argv[1:]
if not re.fullmatch("[a-f0-9]{16}",run) or stage not in ("before","outage","after"):
    raise ValueError("Use verify-replication.ps1")
cfg = {"bootstrap.servers":"b2:9092,b3:9092"}
admin = AdminClient(cfg)
normal = "hydro.experiment.normal."+run
strict = "hydro.experiment.strict."+run
if stage == "before":
    topics = [NewTopic(topic,num_partitions=3,replica_assignment=[[1,2,3],[2,3,1],[3,1,2]],
                       config={"min.insync.replicas":str(minimum)}) for topic,minimum in ((normal,2),(strict,3))]
    for future in admin.create_topics(topics).values():
        future.result(30)


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def ready():
    metadata = admin.list_topics(timeout=8)
    target = {2,3} if stage=="outage" else {1,2,3}
    partitions = {}
    for topic in (normal,strict):
        if topic not in metadata.topics:
            return False
        parts = metadata.topics[topic].partitions
        if len(parts)!=3 or any(set(p.isrs)!=target or p.leader not in target or len(p.replicas)!=3 for p in parts.values()):
            return False
        partitions[topic] = {i:[p.leader,sorted(p.isrs)] for i,p in parts.items()}
    if stage=="before":
        check(partitions[normal][0][0]==1,"Initial leader differs")
    print(stage,json.dumps(partitions))
    return True


for attempt in range(70):
    if ready():
        break
    time.sleep(1)
else:
    raise TimeoutError("ISR did not converge")


def send(topic, partition, marker):
    errors = []
    options = {"enable.idempotence":True} if topic==normal else {"retries":0}
    producer = Producer({**cfg,**options,"acks":"all","delivery.timeout.ms":15000})
    producer.produce(topic,partition=partition,key=run,value=json.dumps(
        {"origin":"synthetic","experiment":run,"event_id":f"{run}-{partition}-{marker}"}),
        on_delivery=lambda err, msg: errors.append(err))
    check(producer.flush(18)==0 and len(errors)==1,"No broker delivery result")
    return errors[0]


for p in range(3):
    check(send(normal,p,stage) is None,"Durable write failed")
if stage=="outage":
    error = send(strict,0,stage)
    check(error and error.code()==KafkaError.NOT_ENOUGH_REPLICAS, "Expected minimum ISR rejection")
    print("Strict rejected",error.code())
else:
    check(send(strict,0,stage) is None,"Strict write failed with full ISR")

if stage=="after":
    consumer = Consumer({**cfg,"group.id":"test-"+run,"enable.auto.commit":False})
    try:
        for topic,p,n in [(normal,0,3),(normal,1,3),(normal,2,3),(strict,0,2)]:
            tp = TopicPartition(topic,p,0)
            lo,hi = consumer.get_watermark_offsets(tp,timeout=10)
            check(lo==0 and hi==n,"Unexpected offset range")
            consumer.assign([tp])
            found = []
            for i in range(n):
                msg = consumer.poll(10)
                check(msg and not msg.error(),"No readback")
                found.append(json.loads(msg.value())["event_id"])
            markers = ["before","outage","after"] if topic==normal else ["before","after"]
            check(found==[f"{run}-{p}-{m}" for m in markers],"Sequence mismatch")
            print("Verified",topic,p,found)
    finally:
        consumer.close()
