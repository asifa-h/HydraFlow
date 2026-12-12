-- Configure referenced station/series limits in serving.station_threshold.
WITH recent AS (
    SELECT *, row_number() OVER (
        PARTITION BY source, site, series_id, kind, unit ORDER BY event_time DESC, received DESC, event_id DESC
    ) AS sample_rank
    FROM hydro.marts.int_latest_measurement
    WHERE origin = 'observed' AND kind IN ('river_water_level','river_discharge')
)
SELECT r.source, r.site, r.series_id, r.kind, r.unit, r.event_time, r.value, t.source_reference,
       CASE
           WHEN t.source_reference IS NULL OR r.value IS NULL THEN 'UNKNOWN'
           WHEN r.kind = 'river_water_level' AND t.datum IS NULL THEN 'UNKNOWN'
           WHEN t.datum IS NOT NULL AND t.datum IS DISTINCT FROM r.observed_datum THEN 'UNKNOWN'
           WHEN r.event_time > current_timestamp
             OR r.event_time < date_add('second', -t.max_age_seconds, current_timestamp) THEN 'UNKNOWN'
           WHEN r.value >= t.high THEN 'HIGH'
           WHEN r.value >= t.elevated THEN 'ELEVATED'
           WHEN r.value >= t.watch THEN 'WATCH'
           ELSE 'NORMAL'
       END AS experimental_status
FROM recent r
LEFT JOIN servingdb.serving.station_threshold t
       ON r.source=t.source AND r.site=t.site AND r.series_id=t.series_id AND r.kind=t.kind AND r.unit=t.unit
WHERE sample_rank=1
ORDER BY r.source,r.site,r.kind,r.series_id;
