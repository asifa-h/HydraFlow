SET ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS serving.station_threshold (
    source text NOT NULL, site text NOT NULL, series_id text NOT NULL, kind text NOT NULL, unit text NOT NULL,
    datum text, watch double precision NOT NULL, elevated double precision NOT NULL, high double precision NOT NULL,
    source_reference text NOT NULL CHECK(length(trim(source_reference))>0),
    max_age_seconds integer NOT NULL CHECK(max_age_seconds>0),
    CHECK(watch<=elevated AND elevated<=high), PRIMARY KEY(source,site,series_id,kind,unit)
);
GRANT SELECT ON serving.station_threshold TO hydra_reader;
