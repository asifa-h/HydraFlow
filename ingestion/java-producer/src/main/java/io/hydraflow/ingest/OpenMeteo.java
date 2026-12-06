package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.time.*;
import java.util.*;

final class OpenMeteo implements SourceAdapter {
    private static final List<String> WEATHER = List.of("temperature_2m","precipitation","rain","relative_humidity_2m","surface_pressure","wind_speed_10m");
    private final String product, site;
    private final double lat, lon;
    private final LocalDate day;
    OpenMeteo(String product, String site, JsonNode point, LocalDate day) {
        if (!Set.of("weather","history","flood").contains(product)) throw new IllegalArgumentException("Unknown product");
        if (point == null || !point.has("latitude") || !point.has("longitude")) throw new IllegalArgumentException("Unknown sampling location");
        this.product=product; this.site=site; this.lat=point.get("latitude").doubleValue(); this.lon=point.get("longitude").doubleValue(); this.day=day;
        if (product.equals("history") && day == null) throw new IllegalArgumentException("history requires YYYY-MM-DD");
    }
    public String id() { return "open-meteo-" + product; }
    public Duration interval() { return product.equals("weather") ? Duration.ofHours(6) : Duration.ofDays(1); }
    public URI request() {
        String endpoint=switch(product) {
            case "flood" -> "https://flood-api.open-meteo.com/v1/flood";
            case "history" -> "https://archive-api.open-meteo.com/v1/archive";
            default -> "https://api.open-meteo.com/v1/forecast";
        };
        String fields=product.equals("flood") ? "daily=river_discharge" : "hourly="+String.join(",",WEATHER);
        String range=product.equals("history") ? "start_date="+day+"&end_date="+day : "forecast_days=1";
        return URI.create(endpoint+"?latitude="+lat+"&longitude="+lon+"&timezone=GMT&"+fields+"&"+range);
    }
    public List<ObjectNode> parse(JsonNode payload, Context ctx) {
        boolean flood = product.equals("flood");
        String period = flood ? "daily" : "hourly";
        JsonNode table=payload.required(period), units=payload.required(period+"_units"), times=table.required("time");
        if (payload.required("utc_offset_seconds").asInt() != 0 || !times.isArray() || times.isEmpty()) throw new IllegalArgumentException("Expected UTC series");
        List<ObjectNode> events=new ArrayList<>();
        for (String field : flood ? List.of("river_discharge") : WEATHER) {
            JsonNode column=table.required(field);
            if (!column.isArray() || column.size()!=times.size()) throw new IllegalArgumentException("Ragged "+field);
            String unit=units.required(field).asText();
            for (int i=0;i<times.size();i++) {
                String iso=times.get(i).asText();
                Instant time=flood ? LocalDate.parse(iso).atStartOfDay(ZoneOffset.UTC).toInstant() : LocalDateTime.parse(iso).toInstant(ZoneOffset.UTC);
                JsonNode cell=column.get(i);
                if (!cell.isNull() && !cell.isNumber()) throw new IllegalArgumentException("Non-numeric "+field);
                Double v=cell.isNull() ? null : cell.doubleValue();
                String origin=product.equals("history") ? "reanalysis" : "forecast";
                String identity=site+"/"+lat+","+lon+"/"+field;
                ObjectNode e=Events.make(id(),origin,site,"sampling_location",lat,lon,field,time,v,unit,v,unit,identity,Json.digest(cell+"|"+unit),ctx);
                ObjectNode meta=(ObjectNode)e.get("metadata");
                meta.put("grid_latitude",payload.required("latitude").doubleValue()).put("grid_longitude",payload.required("longitude").doubleValue());
                meta.put("model_selection",flood ? "GloFAS (API default)" : "API default");
                events.add(e);
            }
        }
        return events;
    }
}
