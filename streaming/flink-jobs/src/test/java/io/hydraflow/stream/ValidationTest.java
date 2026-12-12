package io.hydraflow.stream;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ValidationTest {
    ObjectNode wrap(String raw) {
        var row=Wire.object().put("raw",raw);
        row.putObject("kafka").put("key","simulator:test").put("partition",2).put("offset",7).put("topic","hydro.water-level.raw");
        return row;
    }
    ObjectNode fixture() {
        var e=Wire.object().put("source","simulator").put("schema_version","1.0.0").put("event_id","a".repeat(64))
            .put("record_key","simulator:test").put("sensor_id","test").put("data_origin","synthetic")
            .put("event_type","river_water_level").put("event_time","2020-01-01T00:00:00Z").put("ingestion_time","2020-01-01T00:01:00Z");
        e.put("source_type","simulator").putNull("forecast_issue_time").putNull("forecast_valid_time");
        e.putObject("measurement").put("value",-0.24).put("unit","m").put("original_value",-0.24)
            .put("original_unit","m").putNull("reference_datum");
        e.putObject("location").put("latitude",12).put("longitude",80).put("kind","synthetic_sensor");
        e.putObject("metadata").put("trace_id","test").put("logical_id","id").put("revision","1").put("is_synthetic",true).putNull("raw_object_uri").put("source_record_id","fixture");
        e.putObject("quality").put("status","unvalidated").putArray("flags");
        return e;
    }
    @Test void preservesOffsetsWhenMalformed() {
        var o=Wire.read(Validation.route(wrap("{").toString()));
        assertEquals(Validation.DLQ,o.get("topic").textValue()); assertEquals(7,o.at("/data/kafka/offset").asInt());
        assertEquals("{",o.at("/data/original").asText());
    }
    @Test void negativeGaugeIsValid() {
        var o=Wire.read(Validation.route(wrap(fixture().toString()).toString()));
        assertEquals(Validation.VALID,o.path("topic").asText());
    }
    @Test void rejectsInvalidUnitsCoordinatesKeysAndMissingValues() {
        for (String anomaly:new String[]{"unit","location","key","value"}) {
            var e=fixture();
            switch(anomaly) {
                case "unit" -> e.withObject("/measurement").put("unit","mm");
                case "location" -> e.withObject("/location").put("latitude",100);
                case "key" -> e.put("record_key","another");
                case "value" -> e.withObject("/measurement").putNull("value");
            }
            assertEquals(Validation.DLQ,Wire.read(Validation.route(wrap(e.toString()).toString())).path("topic").asText(),anomaly);
        }
    }
}
