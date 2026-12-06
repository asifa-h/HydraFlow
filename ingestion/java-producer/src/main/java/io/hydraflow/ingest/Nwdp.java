package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;

/** Bounded, resumable pages of two verified CWC DataStore resources. */
final class Nwdp implements SourceAdapter {
    private static final DateTimeFormatter LOCAL=DateTimeFormatter.ofPattern("dd-MM-uuuu HH:mm")
        .withResolverStyle(java.time.format.ResolverStyle.STRICT);
    private final boolean rain;
    private final int offset, limit;
    private final ZoneId zone;
    Nwdp(boolean rain,int offset,int limit,ZoneId zone) {
        if(offset<0 || limit<1 || limit>1000) throw new IllegalArgumentException("Use a nonnegative offset and 1..1000 rows");
        this.rain=rain; this.offset=offset; this.limit=limit; this.zone=zone;
    }
    public String id() { return rain ? "nwdp-rain" : "nwdp-level"; }
    String resource() { return rain ? "c3bc98eb-53f8-4e2d-9e24-fb613d6ae8f3" : "b5776a31-0583-4c27-a2d9-ee81e3b3a03a"; }
    public URI request() {
        return URI.create("https://nwdp.nwic.gov.in/api/3/action/datastore_search?resource_id="+resource()+
            "&filters=%7B%22State%22%3A%22Tamil%20Nadu%22%7D&sort=_id%20asc&include_total=false&offset="+offset+"&limit="+limit);
    }
    public Duration interval() { return Duration.ofDays(1); }
    public List<ObjectNode> parse(JsonNode payload,Context ctx) {
        if (!payload.required("success").asBoolean()) throw new IllegalArgumentException("NWDP request unsuccessful");
        List<ObjectNode> output=new ArrayList<>();
        JsonNode rows=payload.required("result").required("records");
        if (!rows.isArray()) throw new IllegalArgumentException("Expected CWC records");
        for (JsonNode r:rows) {
            String valueField=rain ? "Telemetry Hourly Rainfall (mm)" : "River Water Level Telemetry Hourly (meter)";
            String valueText=r.required(valueField).asText("").trim();
            Double value=valueText.isEmpty() || valueText.equals("-") ? null : Double.valueOf(valueText);
            String unit=rain?"mm":"m", station=r.required("Station").asText(), local=r.required("Data Acquisition Time").asText();
            ObjectNode e=Events.make(id(),"observed",station,"monitoring_station",Double.parseDouble(r.required("Latitude").asText()),
                Double.parseDouble(r.required("Longitude").asText()),rain?"rain":"river_water_level",LocalDateTime.parse(local,LOCAL).atZone(zone).toInstant(),
                value,unit,value,unit,resource()+"/"+r.required("_id").asText(),Json.digest(r.toString()),ctx);
            e.withObject("/location").put("state",r.path("State").asText()).put("district",r.path("District").asText())
                .put("country","India").put("basin_name",r.path("Basin").asText());
            ObjectNode meta=e.withObject("/metadata");
            meta.put("source_station_name",station).put("resource_id",resource()).put("source_local_time",local)
                .put("assumed_time_zone",zone.toString()).put("agency",r.path("Agency").asText());
            if (!rain) {
                meta.set("upstream_zero_gauge",r.path("RL_of_zeroGauge"));
                meta.set("upstream_mean_sea_level",r.path("MeanSeaLevel"));
            }
            e.withObject("/quality").withArray("flags").add("source_timezone_assumed");
            output.add(e);
        }
        return output;
    }
}
