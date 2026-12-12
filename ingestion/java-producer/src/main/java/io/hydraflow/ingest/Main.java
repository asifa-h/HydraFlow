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
        if (args[0].equals("nwdp-rain") || args[0].equals("nwdp-level")) {
            int offset=args.length>1 ? Integer.parseInt(args[1]) : 0;
            int limit=args.length>2 ? Integer.parseInt(args[2]) : 24;
            var zone=java.time.ZoneId.of(System.getenv().getOrDefault("HYDRA_NWDP_ZONE","Asia/Kolkata"));
            var source=new Nwdp(args[0].equals("nwdp-rain"),offset,limit,zone);
            new Ingestion(new RunStore(Path.of(System.getenv().getOrDefault("HYDRA_DATA_DIR",".runtime")))).run(source);
            return;
        }
        String site=args.length>1 ? args[1] : "chennai";
        if (args[0].startsWith("nws-")) {
            var grids=Json.MAPPER.readTree(Path.of("config/nws-grids.json").toFile());
            var source=new Nws(args[0],site,grids.get(site));
            new Ingestion(new RunStore(Path.of(System.getenv().getOrDefault("HYDRA_DATA_DIR",".runtime")))).run(source);
            return;
        }
        SourceAdapter source=args[0].equals("usgs") ? new Usgs(site) : new OpenMeteo(args[0],site,
            Json.MAPPER.readTree(Path.of("config/locations.json").toFile()).get(site),args.length>2 ? LocalDate.parse(args[2]) : null);
        new Ingestion(new RunStore(Path.of(System.getenv().getOrDefault("HYDRA_DATA_DIR",".runtime")))).run(source);
    }
}
