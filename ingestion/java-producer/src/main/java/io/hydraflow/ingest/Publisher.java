package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.time.Duration;
import java.util.*;

final class Publisher implements AutoCloseable {
    private final KafkaProducer<String,String> broker;
    private final Map<String,long[]> offsets=new TreeMap<>();
    private long count;
    Publisher() {
        Properties p=new Properties();
        p.put("bootstrap.servers",System.getenv().getOrDefault("HYDRA_BOOTSTRAP","127.0.0.1:19092"));
        p.put("acks","all"); p.put("enable.idempotence","true"); p.put("compression.type","lz4");
        p.put("delivery.timeout.ms","30000"); p.put("request.timeout.ms","12000"); p.put("max.block.ms","30000");
        broker=new KafkaProducer<>(p,new StringSerializer(),new StringSerializer());
    }
    void send(ObjectNode e) throws Exception { send(Events.topic(e),e.required("record_key").asText(),e.toString()); }
    void send(String topic,String key,String json) throws Exception {
        // Bound each run's evidence to acknowledged coordinates. A crash may replay a prefix.
        RecordMetadata m=broker.send(new ProducerRecord<>(topic,key,json)).get();
        long[] span=offsets.computeIfAbsent(topic+"/"+m.partition(),p->new long[]{m.offset(),m.offset(),0});
        span[1]=m.offset(); span[2]++; count++;
    }
    void report(ObjectNode manifest) { manifest.put("acknowledged",count).set("partitions",Json.MAPPER.valueToTree(offsets)); }
    public void close() { broker.close(Duration.ofSeconds(10)); }
}
