package io.hydraflow.ingest;

import java.nio.file.*;
import java.time.LocalDate;

public final class Main {
    public static void main(String[] args) throws Exception {
        if (args.length==0) throw new IllegalArgumentException("Use weather|history|flood <sampling-point> [date], usgs <station>, or simulate <count> <seed> <sensors> <rate> <fault fraction>");
        if (args[0].equals("simulate")) {
            if (args.length!=6) throw new IllegalArgumentException("simulate count seed sensors events/sec faultFraction");
            Simulator.run(Long.parseLong(args[1]),Long.parseLong(args[2]),Integer.parseInt(args[3]),Integer.parseInt(args[4]),Double.parseDouble(args[5])); return;
        }
        String site=args.length>1 ? args[1] : "chennai";
        SourceAdapter source=args[0].equals("usgs") ? new Usgs(site) : new OpenMeteo(args[0],site,
            Json.MAPPER.readTree(Path.of("config/locations.json").toFile()).get(site),args.length>2 ? LocalDate.parse(args[2]) : null);
        new Ingestion(new RunStore(Path.of(System.getenv().getOrDefault("HYDRA_DATA_DIR",".runtime")))).run(source);
    }
}
