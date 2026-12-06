package io.hydraflow.stream;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.util.Collector;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;

final class Wire implements KafkaRecordDeserializationSchema<String> {
    static final ObjectMapper JSON=new ObjectMapper();
    static ObjectNode object() { return JSON.createObjectNode(); }
    static ObjectNode read(String text) {
        try { return (ObjectNode)JSON.readTree(text); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid JSON object",e); }
    }
    public TypeInformation<String> getProducedType() { return Types.STRING; }
    public void deserialize(ConsumerRecord<byte[],byte[]> row, Collector<String> out) {
        ObjectNode meta=object().put("topic",row.topic()).put("partition",row.partition()).put("offset",row.offset());
        meta.put("key",row.key()==null ? null : new String(row.key(),StandardCharsets.UTF_8));
        ObjectNode envelope=object(); envelope.set("kafka",meta);
        envelope.put("raw",row.value()==null ? null : new String(row.value(),StandardCharsets.UTF_8));
        out.collect(envelope.toString());
    }
    static String route(String topic,String key,ObjectNode data) {
        ObjectNode out=object().put("topic",topic).put("key",key); out.set("data",data); return out.toString();
    }
    static final class Sink implements KafkaRecordSerializationSchema<String> {
        public ProducerRecord<byte[],byte[]> serialize(String record,KafkaSinkContext ctx,Long timestamp) {
            ObjectNode n=read(record);
            return new ProducerRecord<>(n.get("topic").asText(),n.get("key").asText().getBytes(StandardCharsets.UTF_8),
                n.get("data").toString().getBytes(StandardCharsets.UTF_8));
        }
    }
}
