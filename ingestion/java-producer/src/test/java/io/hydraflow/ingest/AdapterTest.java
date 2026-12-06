package io.hydraflow.ingest;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import java.time.*;
import com.fasterxml.jackson.databind.node.ObjectNode;

class AdapterTest {
    final SourceAdapter.Context ctx=new SourceAdapter.Context("test",Instant.EPOCH,"file:///synthetic-test-fixture");
    final OpenMeteo flood=new OpenMeteo("flood","test",Json.object().put("latitude",10).put("longitude",78),null);
    ObjectNode floodFixture() throws Exception {
        return (ObjectNode)Json.MAPPER.readTree("""
          {"latitude":10,"longitude":78,"utc_offset_seconds":0,"daily_units":{"river_discharge":"m³/s"},
           "daily":{"time":["2020-01-01"],"river_discharge":[2.5]}}
          """);
    }
    @Test void forecastIdentitySurvivesRetry() throws Exception {
        var data=floodFixture(); var e=flood.parse(data,ctx).get(0);
        assertEquals("forecast",e.path("data_origin").textValue());
        assertTrue(e.get("forecast_issue_time").isNull());
        assertEquals("2020-01-01T00:00:00Z",e.get("forecast_valid_time").textValue());
        assertEquals(e.get("event_id"),flood.parse(data,new SourceAdapter.Context("retry",Instant.now(),"another")).get(0).get("event_id"));
        data.withObject("/daily").withArray("river_discharge").set(0,Json.MAPPER.getNodeFactory().numberNode(3));
        var corrected=flood.parse(data,ctx).get(0);
        assertNotEquals(e.get("event_id"),corrected.get("event_id"));
        assertEquals(e.at("/metadata/logical_id"),corrected.at("/metadata/logical_id"));
    }
    @Test void rejectsRaggedColumns() throws Exception {
        var data=floodFixture(); data.withObject("/daily").withArray("time").add("2020-01-02");
        assertThrows(IllegalArgumentException.class,()->flood.parse(data,ctx));
    }
    @Test void preservesNegativeGaugeAndProvisionalFlag() throws Exception {
        var payload=Json.MAPPER.readTree("""
          {"features":[{"id":"test-only","geometry":{"coordinates":[-80,26]},"properties":{"parameter_code":"00065",
          "monitoring_location_id":"USGS-TEST","time_series_id":"test","last_modified":"2020-12-01T00:00:00Z",
          "unit_of_measure":"ft","value":"-2","time":"2020-12-01T00:00:00+00:00","approval_status":"Provisional"}}]}
          """);
        var event=new Usgs("USGS-TEST").parse(payload,ctx).get(0);
        assertEquals(-0.6096,event.at("/measurement/value").asDouble(),1e-9);
        assertEquals("provisional",event.at("/quality/flags/0").asText());
    }
    @Test void blocksExternalPagination() throws Exception {
        var data=Json.MAPPER.readTree("{\"links\":[{\"rel\":\"next\",\"href\":\"https://example.com\"}]}");
        assertThrows(IllegalArgumentException.class,()->new Usgs("USGS-TEST").next(data));
    }
    @Test void honorsRateLimitAndPermanentErrors() {
        assertTrue(HttpSource.retryStatus(429)); assertFalse(HttpSource.retryStatus(403));
        assertEquals(10000,HttpSource.retryMillis("10",0,Instant.EPOCH));
    }
}
