package io.hydraflow.stream;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.time.*;
import java.util.*;

final class Validation {
    private static final com.networknt.schema.JsonSchema CONTRACT =
        com.networknt.schema.JsonSchemaFactory.getInstance(com.networknt.schema.SpecVersion.VersionFlag.V202012)
            .getSchema(Objects.requireNonNull(Validation.class.getResourceAsStream("/environment-v1.json")));
    static final String VALID="hydro.environment.validated", DLQ="hydro.dead-letter";
    private static final Map<String,String> UNITS=Map.ofEntries(Map.entry("temperature_2m","°C"),Map.entry("precipitation","mm"),
        Map.entry("rain","mm"),Map.entry("relative_humidity_2m","%"),Map.entry("surface_pressure","hPa"),Map.entry("wind_speed_10m","km/h"),
        Map.entry("river_discharge","m³/s"),Map.entry("reservoir_discharge","m³/s"),Map.entry("river_water_level","m"),
        Map.entry("air_temperature","°C"),Map.entry("barometric_pressure","hPa"),Map.entry("wind_speed","km/h"),Map.entry("relative_humidity","%"));
    static String text(JsonNode e,String field) {
        JsonNode n=e.at(field); if (!n.isTextual() || n.asText().isBlank()) throw new IllegalArgumentException("Missing "+field);
        return n.asText();
    }
    private static double number(JsonNode n,String path) {
        JsonNode v=n.at(path); if (!v.isNumber() || !Double.isFinite(v.doubleValue())) throw new IllegalArgumentException("Expected finite "+path);
        return v.doubleValue();
    }
    static String route(String input) {
        ObjectNode row=Wire.read(input), kafka=(ObjectNode)row.get("kafka"); String key=kafka.path("key").asText("");
        ObjectNode e=null; String code="MALFORMED_JSON";
        try {
            e=Wire.read(row.path("raw").asText());
            if(e==null) throw new IllegalArgumentException("Null payload");
            code="CONTRACT";
            var violations=CONTRACT.validate(e);
            if (!violations.isEmpty()) throw new IllegalArgumentException(violations.iterator().next().getMessage());
            if (!"1.0.0".equals(text(e,"/schema_version"))) throw new IllegalArgumentException("Unsupported schema version");
            if (!text(e,"/event_id").matches("[a-f0-9]{64}")) throw new IllegalArgumentException("Invalid event ID");
            if (!key.equals(text(e,"/source")+":"+text(e,"/sensor_id")) || !key.equals(text(e,"/record_key"))) throw new IllegalArgumentException("Record key mismatch");
            String origin=text(e,"/data_origin");
            if (!Set.of("observed","forecast","synthetic","reanalysis").contains(origin) || !e.at("/metadata/is_synthetic").isBoolean()
                || origin.equals("synthetic")!=e.at("/metadata/is_synthetic").asBoolean()) throw new IllegalArgumentException("Inconsistent origin");
            text(e,"/metadata/trace_id"); text(e,"/metadata/logical_id"); text(e,"/metadata/revision");
            if (!e.at("/quality/flags").isArray()) throw new IllegalArgumentException("Expected quality flags");
            Instant time=Instant.parse(text(e,"/event_time")), received=Instant.parse(text(e,"/ingestion_time"));
            if (origin.equals("forecast") && !time.equals(Instant.parse(text(e,"/forecast_valid_time")))) throw new IllegalArgumentException("Forecast validity mismatch");
            if (Math.abs(number(e,"/location/latitude"))>90 || Math.abs(number(e,"/location/longitude"))>180) throw new IllegalArgumentException("Coordinate range");
            String type=text(e,"/event_type"),unit=text(e,"/measurement/unit");
            if (!unit.equals(UNITS.get(type))) throw new IllegalArgumentException("Unsupported measurement or unit");
            double value=number(e,"/measurement/value");
            if ((Set.of("rain","precipitation","wind_speed_10m").contains(type) && value<0) ||
                (Set.of("relative_humidity_2m","relative_humidity").contains(type) && (value<0 || value>100))) throw new IllegalArgumentException("Measurement outside physical range");
            ObjectNode quality=e.withObject("/quality"); quality.put("status","validated");
            if ("observed".equals(origin) && time.isBefore(received.minus(Duration.ofHours(6)))) quality.withArray("flags").add("stale_at_ingestion");
            e.withObject("/metadata").put("validated_at", Instant.now().toString()).set("kafka",kafka);
            return Wire.route(VALID,key,e);
        } catch (RuntimeException err) {
            ObjectNode dlq=Wire.object().put("error_code",code).put("reason",err.toString()).put("failed_at",Instant.now().toString()).put("retry_count",0);
            dlq.set("original",row.get("raw")); dlq.set("kafka",kafka);
            dlq.put("source",e==null ? key.split(":",2)[0] : e.path("source").asText(null));
            dlq.put("schema_version",e==null ? null : e.path("schema_version").asText(null));
            dlq.put("trace_id",e==null ? null : e.at("/metadata/trace_id").asText(null));
            return Wire.route(DLQ,key,dlq);
        }
    }
}
