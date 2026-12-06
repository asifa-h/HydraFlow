package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.*;
import java.time.*;

final class RunStore {
    private final Path root;
    RunStore(Path root) { this.root=root; }
    Path state(String key) throws IOException {
        return Files.createDirectories(root.resolve("state")).resolve(Json.digest(key));
    }
    String archive(String source, byte[] data, Instant received) throws IOException {
        Path dir=Files.createDirectories(root.resolve("bronze").resolve(source).resolve(received.toString().substring(0,10)));
        Path file=dir.resolve(Json.digest(data)+".json");
        if (!Files.exists(file)) atomic(file,data);
        return file.toAbsolutePath().toUri().toString();
    }
    void manifest(ObjectNode run) throws IOException {
        Path dir=Files.createDirectories(root.resolve("manifests"));
        atomic(dir.resolve(run.required("trace_id").asText()+".json"),Json.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(run));
    }
    static void atomic(Path file, byte[] bytes) throws IOException {
        Path tmp=Files.createTempFile(file.getParent(),".pending-",".tmp");
        try {
            Files.write(tmp,bytes);
            Files.move(tmp,file,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(tmp); }
    }
}
