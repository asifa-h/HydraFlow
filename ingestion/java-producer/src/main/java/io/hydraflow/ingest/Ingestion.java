package io.hydraflow.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.net.URI;
import java.nio.channels.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;

final class Ingestion {
    private final RunStore store;
    private final HttpSource http=new HttpSource();
    Ingestion(RunStore store) { this.store=store; }
    void run(SourceAdapter adapter) throws Exception {
        Path cursor=store.state(adapter.request().toString());
        try (FileChannel file=FileChannel.open(cursor.resolveSibling(cursor.getFileName()+".lock"),StandardOpenOption.CREATE,StandardOpenOption.WRITE);
             FileLock lock=file.tryLock()) {
            if (lock==null) throw new IllegalStateException("Another run owns this request");
            if (Files.exists(cursor)) {
                JsonNode previous=Json.MAPPER.readTree(cursor.toFile());
                Instant last=Instant.parse(previous.required("finished").asText());
                if (adapter.id().equals("open-meteo-history") || Instant.now().isBefore(last.plus(adapter.interval()))) {
                    System.out.println(previous); return;
                }
            }
            execute(adapter,cursor);
        }
    }
    private void execute(SourceAdapter adapter,Path cursor) throws Exception {
        String trace=UUID.randomUUID().toString();
        ObjectNode run=Json.object().put("trace_id",trace).put("source",adapter.id()).put("started",Instant.now().toString());
        run.put("status","running");
        ArrayNode pages=run.putArray("pages");
        store.manifest(run);
        try (Publisher publisher=new Publisher()) {
            try {
                URI url=adapter.request();
                Set<URI> seen=new HashSet<>();
                while (url!=null) {
                    if (!seen.add(url) || seen.size()>1000) throw new IllegalStateException("Pagination loop or page budget exceeded");
                    long requestStart = System.nanoTime();
                    byte[] bytes;
                    try {
                        bytes = http.get(url);
                    } catch (java.io.IOException | InterruptedException failure) {
                        run.put("http_failed", true);
                        throw failure;
                    } finally {
                        run.put("last_http_seconds", (System.nanoTime() - requestStart) / 1_000_000_000.0);
                    }
                    Instant received=Instant.now();
                    String raw=store.archive(adapter.id(),bytes,received);
                    pages.addObject().put("request",url.toString()).put("received",received.toString()).put("raw_object_uri",raw).put("sha256",Json.digest(bytes));
                    // Write the upstream request receipt before any consumer can observe this page.
                    store.manifest(run);
                    JsonNode payload=Json.MAPPER.readTree(bytes);
                    for (ObjectNode event:adapter.parse(payload,new SourceAdapter.Context(trace,received,raw))) publisher.send(event);
                    url=adapter.next(payload);
                }
                run.put("status","success");
            } catch (Exception e) {
                run.put("status","failed").put("error",e.toString()); throw e;
            } finally {
                publisher.report(run); run.put("finished",Instant.now().toString()); store.manifest(run);
                System.out.println(run);
            }
        }
        RunStore.atomic(cursor,Json.MAPPER.writeValueAsBytes(run));
    }
}
