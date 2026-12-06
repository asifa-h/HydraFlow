package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.time.*;
import java.util.*;

final class Usgs implements SourceAdapter {
    private final String station;
    Usgs(String station) {
        if (!station.matches("USGS-[0-9A-Za-z-]{1,32}")) throw new IllegalArgumentException("Expected an upstream USGS station ID");
        this.station=station;
    }
    public String id() { return "usgs-continuous"; }
    public Duration interval() { return Duration.ofMinutes(15); }
    public URI request() {
        return URI.create("https://api.waterdata.usgs.gov/ogcapi/v1/collections/latest-continuous/items?f=json&limit=100&monitoring_location_id="+station);
    }
    public URI next(JsonNode payload) {
        for (JsonNode link:payload.path("links")) if ("next".equals(link.path("rel").asText())) {
            URI uri=URI.create(link.required("href").asText());
            if (!"https".equals(uri.getScheme()) || !"api.waterdata.usgs.gov".equals(uri.getHost()) ||
                uri.getUserInfo()!=null || uri.getPort()!=-1 || !uri.getPath().equals(request().getPath())) throw new IllegalArgumentException("Unexpected pagination target");
            return uri;
        }
        return null;
    }
    public List<ObjectNode> parse(JsonNode payload, Context ctx) {
        List<ObjectNode> result=new ArrayList<>();
        JsonNode features=payload.required("features");
        if (!features.isArray()) throw new IllegalArgumentException("Expected GeoJSON features");
        for (JsonNode feature:features) {
            JsonNode p=feature.required("properties");
            String code=p.required("parameter_code").asText();
            if (!Set.of("00060","00065").contains(code)) continue;
            String site=p.required("monitoring_location_id").asText();
            if (!station.equals(site)) throw new IllegalArgumentException("Unexpected station");
            boolean level=code.equals("00065");
            String originalUnit=p.required("unit_of_measure").asText();
            double scale=switch(originalUnit) {
                case "ft" -> level ? 0.3048 : Double.NaN;
                case "ft3/s", "ft^3/s", "ft³/s" -> level ? Double.NaN : 0.028316846592;
                default -> Double.NaN;
            };
            if (!Double.isFinite(scale)) throw new IllegalArgumentException("Unsupported USGS unit "+originalUnit+" for "+code);
            JsonNode coords=feature.required("geometry").required("coordinates");
            String revision=p.required("last_modified").asText();
            Double raw=p.required("value").isNull() ? null : Double.valueOf(p.get("value").asText());
            ObjectNode e=Events.make(id(),"observed",site,"monitoring_station",coords.required(1).doubleValue(),coords.required(0).doubleValue(),
                level ? "river_water_level" : "river_discharge",Instant.parse(p.required("time").asText()),raw,originalUnit,raw==null ? null : raw*scale,
                level ? "m" : "m³/s",p.required("time_series_id").asText(),revision,ctx);
            ObjectNode meta=(ObjectNode)e.get("metadata");
            meta.put("feature_id",feature.required("id").asText()).set("qualifier",p.path("qualifier"));
            meta.set("approval_status",p.required("approval_status"));
            if ("Provisional".equalsIgnoreCase(p.path("approval_status").asText())) e.withObject("/quality").withArray("flags").add("provisional");
            result.add(e);
        }
        return result;
    }
}
