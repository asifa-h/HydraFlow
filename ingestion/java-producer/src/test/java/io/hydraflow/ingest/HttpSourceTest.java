package io.hydraflow.ingest;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class HttpSourceTest {
    @Test void timeoutThenRateLimitThenSuccess() throws Exception {
        var http = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        var hits = new AtomicInteger();
        http.createContext("/fixture", exchange -> {
            try (exchange) {
                switch (hits.incrementAndGet()) {
                    case 1 -> {
                        try { Thread.sleep(750); }
                        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                    }
                    case 2 -> {
                        exchange.getResponseHeaders().set("Retry-After","0");
                        exchange.sendResponseHeaders(429,-1);
                    }
                    default -> {
                        exchange.sendResponseHeaders(200,2);
                        exchange.getResponseBody().write(new byte[]{123,125});
                    }
                }
            }
        });
        http.start();
        try {
            URI uri = URI.create("http://127.0.0.1:"+http.getAddress().getPort()+"/fixture");
            assertArrayEquals(new byte[]{123,125},new HttpSource(Duration.ofMillis(400)).get(uri));
            assertEquals(3,hits.get());
        } finally {
            http.stop(0);
        }
    }
}
