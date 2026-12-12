SELECT source, site, series_id, kind, unit, event_time, value, observed_datum, event_id
FROM hydro.marts.int_latest_measurement
WHERE origin = 'observed'
ORDER BY source, site, kind, event_time;
