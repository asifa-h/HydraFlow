package io.hydraflow.stream;

import java.time.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.*;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.*;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

public final class StreamJob {
    static final class OncePerRevision extends KeyedProcessFunction<String,String,String> {
        private transient ValueState<Boolean> seen;
        @Override public void open(Configuration c) {
            var desc=new ValueStateDescriptor<>("seen",Boolean.class);
            desc.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofDays(7)).build());
            seen=getRuntimeContext().getState(desc);
        }
        public void processElement(String value,Context ctx,Collector<String> out) throws Exception {
            if (!Boolean.TRUE.equals(seen.value())) { seen.update(true); out.collect(value); }
        }
    }
    static final class Summary extends ProcessWindowFunction<String,String,String,TimeWindow> {
        public void process(String key,Context ctx,Iterable<String> rows,Collector<String> out) {
            int count=0; double sum=0;
            for (String row:rows) { count++; sum+=Wire.read(row).at("/data/measurement/value").asDouble(); }
            ObjectNode summary=Wire.object().put("series",key).put("count",count).put("mean",sum/count)
                .put("start",Instant.ofEpochMilli(ctx.window().getStart()).toString()).put("end",Instant.ofEpochMilli(ctx.window().getEnd()).toString());
            out.collect(Wire.route("hydro.environment.aggregated",key,summary));
        }
    }
    public static void main(String[] args) throws Exception {
        String brokers=System.getenv().getOrDefault("HYDRA_BOOTSTRAP","kafka:9092");
        var env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); env.enableCheckpointing(10000);
        var source=KafkaSource.<String>builder().setBootstrapServers(brokers).setGroupId("hydraflow-validation-v1")
            .setTopics("hydro.weather.raw","hydro.rainfall.raw","hydro.water-level.raw","hydro.river-discharge.raw","hydro.reservoir.raw")
            .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST)).setDeserializer(new Wire()).build();
        var routed=env.fromSource(source,WatermarkStrategy.noWatermarks(),"raw Kafka records").uid("raw-v1")
            .map(Validation::route).name("validate and retain coordinates").uid("validation-v1");
        var bad=routed.filter(r->Validation.DLQ.equals(Wire.read(r).path("topic").asText()));
        var valid=routed.filter(r->Validation.VALID.equals(Wire.read(r).path("topic").asText()))
            .keyBy(r->Wire.read(r).at("/data/event_id").asText()).process(new OncePerRevision()).uid("dedup-v1");
        var late=new OutputTag<String>("late-observations"){};
        // Only the isolated development cluster opts into synthetic event-time windows.
        final boolean lab = "isolated-test".equals(System.getenv("HYDRA_LAB_WINDOWS"));
        var hourly=valid.filter(r -> {
                var event=Wire.read(r).get("data");
                return "observed".equals(event.path("data_origin").asText())
                    || (lab && "synthetic".equals(event.path("data_origin").asText())
                        && "recovery-lab".equals(event.path("source").asText()));
            })
            .assignTimestampsAndWatermarks(WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofMinutes(10)).withIdleness(Duration.ofMinutes(2))
                .withTimestampAssigner((r,t)->Instant.parse(Wire.read(r).at("/data/event_time").asText()).toEpochMilli()))
            .keyBy(r->{var e=Wire.read(r).get("data");return e.path("record_key").asText()+":"+e.path("event_type").asText()+":"+e.at("/metadata/source_record_id").asText();})
            .window(TumblingEventTimeWindows.of(Duration.ofHours(1))).allowedLateness(org.apache.flink.streaming.api.windowing.time.Time.minutes(5))
            .sideOutputLateData(late).process(new Summary()).uid("hourly-v1");
        var missed=hourly.getSideOutput(late).map(r->{var n=Wire.read(r);n.put("topic","hydro.late-events");return n.toString();});
        var sink=KafkaSink.<String>builder().setBootstrapServers(brokers).setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(new Wire.Sink()).build();
        valid.union(bad,hourly,missed).sinkTo(sink).uid("output-v1");
        env.execute("HydraFlow environmental validation");
    }
}
