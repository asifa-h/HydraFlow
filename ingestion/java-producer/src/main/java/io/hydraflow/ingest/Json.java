package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

final class Json {
    static final ObjectMapper MAPPER = new ObjectMapper();
    static ObjectNode object() { return MAPPER.createObjectNode(); }
    static String digest(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    static String digest(String text) { return digest(text.getBytes(StandardCharsets.UTF_8)); }
    private Json() {}
}
