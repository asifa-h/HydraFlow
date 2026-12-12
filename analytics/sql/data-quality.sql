SELECT source, origin, revision_count, logical_measurements, provisional_count, stale_count, stale_fraction
FROM hydro.marts.mart_source_quality ORDER BY source, origin;
