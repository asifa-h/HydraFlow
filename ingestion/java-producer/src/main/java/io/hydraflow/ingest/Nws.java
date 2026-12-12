package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.time.*;
import java.util.*;

final class Nws implements SourceAdapter {
    private record Variable(String property,String kind,String original,String canonical,double factor) {}
    private static final List<Variable> VARIABLES=List.of(
        new Variable("temperature","air_temperature","wmoUnit:degC","°C",1),
        new Variable("relativeHumidity","relative_humidity","wmoUnit:percent","%",1),
        new Variable("barometricPressure","barometric_pressure","wmoUnit:Pa","hPa",0.01),
        new Variable("windSpeed","wind_speed","wmoUnit:km_h-1","km/h",1));
    private final String product, key;
    private final JsonNode grid;
    Nws(String product,String key,JsonNode grid) {
        this.product=product; this.key=key; this.grid=grid;
        switch(product) {
            case "nws-observation" -> { if (!key.matches("[A-Z0-9]{3,8}")) throw new IllegalArgumentException("Invalid NWS station identifier"); }
            case "nws-alerts" -> { if (!key.matches("[A-Z]{2}")) throw new IllegalArgumentException("Expected a two-letter NWS area"); }
            case "nws-forecast" -> { if (grid==null || !grid.required("grid").asText().matches("[A-Z]{3}/[0-9]+,[0-9]+")) throw new IllegalArgumentException("Unknown NWS forecast grid"); }
            default -> throw new IllegalArgumentException("Unknown NWS product");
        }
    }
    public String id() { return product; }
    public Duration interval() { return product.equals("nws-alerts") ? Duration.ofMinutes(5) : Duration.ofHours(1); }
    public URI request() {
        String path=switch(product) {
            case "nws-alerts" -> "/alerts/active?area="+key;
            case "nws-forecast" -> "/gridpoints/"+grid.required("grid").asText()+"/forecast";
            default -> "/stations/"+key+"/observations/latest";
        };
        return URI.create("https://api.weather.gov"+path);
    }
    public List<ObjectNode> parse(JsonNode payload,Context ctx) {
        List<ObjectNode> result=new ArrayList<>();
        if (product.equals("nws-alerts")) {
            for (JsonNode feature:payload.required("features")) {
                JsonNode p=feature.required("properties");
                String id=p.required("id").asText();
                ObjectNode alert=Notices.make(product,"official_alert",id,id,(ObjectNode)feature,ctx);
                alert.put("severity",p.required("severity").asText()).put("expires",p.required("expires").asText())
                    .put("effective",p.required("effective").asText()).put("event",p.required("event").asText());
                result.add(alert);
            }
            return result;
        }
        JsonNode p=payload.required("properties");
        if (product.equals("nws-forecast")) {
            String updated=p.required("updateTime").asText();
            for (JsonNode period:p.required("periods")) {
                String unit=period.required("temperatureUnit").asText();
                double raw=period.required("temperature").doubleValue();
                double value=switch(unit) {case "F" -> (raw-32)*5/9; case "C" -> raw; default -> throw new IllegalArgumentException("Unknown temperature unit "+unit);};
                ObjectNode event=Events.make(product,"forecast",key,"sampling_location",grid.required("latitude").asDouble(),grid.required("longitude").asDouble(),
                    "air_temperature",Instant.parse(period.required("startTime").asText()),raw,unit,value,"°C",grid.required("grid").asText(),updated,ctx);
                event.withObject("/metadata").put("period_name",period.path("name").asText()).put("period_end",period.required("endTime").asText())
                    .put("provider_update_time",updated).put("grid",grid.required("grid").asText());
                result.add(event);
            }
            return result;
        }
        JsonNode coords=payload.required("geometry").required("coordinates");
        for (Variable v:VARIABLES) {
            JsonNode field=p.required(v.property());
            if (!v.original().equals(field.required("unitCode").asText())) throw new IllegalArgumentException("Unexpected "+v.property()+" unit");
            JsonNode reading=field.required("value");
            Double raw=reading.isNull() ? null : reading.doubleValue();
            ObjectNode e=Events.make(product,"observed",key,"monitoring_station",coords.required(1).asDouble(),coords.required(0).asDouble(),
                v.kind(),Instant.parse(p.required("timestamp").asText()),raw,v.original(),raw==null?null:raw*v.factor(),v.canonical(),
                payload.required("id").asText(),Json.digest(field.toString()),ctx);
            e.withObject("/metadata").set("source_quality_control",field.path("qualityControl"));
            result.add(e);
        }
        return result;
    }
}
