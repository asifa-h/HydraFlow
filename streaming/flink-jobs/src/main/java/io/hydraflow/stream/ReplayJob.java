package io.hydraflow.stream;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/** A separate Flink topology whose sinks can only address replay topics. */
public final class ReplayJob {
    public static void main(String[] args) throws Exception {
        var env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(10000);
        var input=KafkaSource.<String>builder().setBootstrapServers("kafka:9092").setTopics("hydro.replay.events")
            .setGroupId("hydraflow-replay-v1").setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
            .setDeserializer(new Wire()).build();
        var routed=env.fromSource(input,WatermarkStrategy.noWatermarks(),"isolated replay").uid("replay-input-v1")
            .map(Validation::route);
        var good=routed.filter(s->Validation.VALID.equals(Wire.read(s).path("topic").asText()))
            .keyBy(s->{var data=Wire.read(s).get("data");var replay=data.at("/metadata/replay");
                return replay.path("session_id").asText()+"/"+replay.path("generation").asInt()+"/"+data.path("event_id").asText();})
            .process(new StreamJob.OncePerRevision()).uid("replay-dedup-v1");
        var rejected=routed.filter(s->Validation.DLQ.equals(Wire.read(s).path("topic").asText()));
        var output=good.union(rejected).map(s->{var n=Wire.read(s);
            n.put("topic",Validation.VALID.equals(n.get("topic").asText())?"hydro.replay.validated":"hydro.replay.dead-letter");
            return n.toString();});
        output.sinkTo(KafkaSink.<String>builder().setBootstrapServers("kafka:9092")
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).setRecordSerializer(new Wire.Sink()).build()).uid("replay-sink-v1");
        env.execute("HydraFlow isolated historical replay");
    }
}
