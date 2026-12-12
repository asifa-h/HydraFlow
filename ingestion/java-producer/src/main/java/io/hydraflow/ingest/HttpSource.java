package io.hydraflow.ingest;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ThreadLocalRandom;

final class HttpSource {
    private final Duration timeout;
    HttpSource() { this(Duration.ofSeconds(30)); }
    HttpSource(Duration timeout) { this.timeout=timeout; }
    private final HttpClient client=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(12)).build();
    static boolean retryStatus(int status) { return status==408 || status==429 || status>=500; }
    static long retryMillis(String header, int attempt, Instant now) {
        long backoff=(1L<<attempt)*500 + ThreadLocalRandom.current().nextLong(250);
        if (header.isBlank()) return backoff;
        try { return Math.max(backoff, Math.multiplyExact(Long.parseLong(header),1000)); }
        catch (NumberFormatException ignored) {
            try { return Math.max(backoff, Duration.between(now,ZonedDateTime.parse(header,DateTimeFormatter.RFC_1123_DATE_TIME).toInstant()).toMillis()); }
            catch (java.time.format.DateTimeParseException invalid) { return backoff; }
        }
    }
    byte[] get(URI uri) throws IOException, InterruptedException {
        HttpRequest request=HttpRequest.newBuilder(uri).timeout(timeout).header("User-Agent","HydraFlowResearch/0.1").GET().build();
        for (int n=0;n<4;n++) {
            HttpResponse<byte[]> response;
            try { response=client.send(request,HttpResponse.BodyHandlers.ofByteArray()); }
            catch (IOException e) {
                if (n==3) throw e;
                Thread.sleep(retryMillis("",n,Instant.now())); continue;
            }
            int code=response.statusCode();
            if (code==200) return response.body();
            if (!retryStatus(code) || n==3) throw new IOException(uri.getHost()+" HTTP "+code);
            long delay=retryMillis(response.headers().firstValue("Retry-After").orElse(""),n,Instant.now());
            if (delay>120000) throw new IOException("Source requested a longer retry interval: "+delay+" ms");
            Thread.sleep(delay);
        }
        throw new IOException("No response");
    }
}
