package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

interface SourceAdapter {
    String id();
    URI request();
    Duration interval();
    List<ObjectNode> parse(JsonNode payload, Context context);
    default URI next(JsonNode payload) { return null; }
    record Context(String run, Instant received, String rawUri) {}
}
