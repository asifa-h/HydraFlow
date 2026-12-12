package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;

final class Events {
    static ObjectNode make(String source, String origin, String site, String kind, double lat, double lon,
            String variable, Instant time, Double original, String originalUnit, Double value, String unit,
            String recordId, String revision, SourceAdapter.Context ctx) {
        ObjectNode e = Json.object();
        String logical = Json.digest(Json.MAPPER.valueToTree(java.util.List.of(source,site,recordId,variable,time.toString())).toString());
        e.put("event_id",Json.digest(logical + "|" + revision));
        e.put("schema_version","1.0.0").put("source",source).put("source_type",origin.equals("synthetic") ? "simulator" : "api");
        e.put("data_origin",origin).put("sensor_id",site).put("record_key",source + ":" + site);
        e.put("event_type",variable).put("event_time",time.toString()).put("ingestion_time",ctx.received().toString());
        e.putNull("forecast_issue_time");
        e.put("forecast_valid_time",origin.equals("forecast") ? time.toString() : null);
        e.putObject("location").put("latitude",lat).put("longitude",lon).put("kind",kind).putNull("basin_id");
        e.putObject("measurement").put("original_value",original).put("original_unit",originalUnit)
            .put("value",value).put("unit",unit).putNull("reference_datum");
        e.putObject("quality").put("status","unvalidated").putArray("flags");
        e.putObject("metadata").put("is_synthetic",origin.equals("synthetic")).put("trace_id",ctx.run())
            .put("raw_object_uri",ctx.rawUri()).put("source_record_id",recordId)
            .put("logical_id",logical).put("revision",revision);
        return e;
    }
    static String topic(ObjectNode event) {
        return switch(event.path("event_type").asText()) {
            case "official_alert" -> "hydro.official-alerts.raw";
            case "station_metadata" -> "hydro.station-metadata";
            case "rain", "precipitation" -> "hydro.rainfall.raw";
            case "river_water_level" -> "hydro.water-level.raw";
            case "river_discharge" -> "hydro.river-discharge.raw";
            case "reservoir_discharge" -> "hydro.reservoir.raw";
            default -> "hydro.weather.raw";
        };
    }
    private Events() {}
}
