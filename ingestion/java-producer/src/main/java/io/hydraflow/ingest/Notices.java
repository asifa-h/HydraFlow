package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.node.ObjectNode;

/** Non-measurement contracts retain upstream geometry and document identity. */
final class Notices {
    static ObjectNode make(String source, String type, String key, String upstreamId, ObjectNode feature, SourceAdapter.Context ctx) {
        ObjectNode result=Json.object().put("schema_version","1.0.0").put("source",source).put("event_type",type)
            .put("record_key",source+":"+key).put("source_record_id",upstreamId)
            .put("event_id",Json.digest(source+"|"+upstreamId+"|"+feature)).put("ingestion_time",ctx.received().toString());
        result.putObject("metadata").put("trace_id",ctx.run()).put("raw_object_uri",ctx.rawUri()).put("is_synthetic",false);
        result.set("feature",feature);
        return result;
    }
    private Notices() {}
}
