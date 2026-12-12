-- Latest revision at each valid time. Keep distinct gauge series and datums separate.
SELECT source, site, series_id, observed_datum, event_time, value, unit,
       value - lag(value) OVER (
           PARTITION BY source, site, series_id, unit, observed_datum ORDER BY event_time, event_id
       ) AS change_since_previous
FROM hydro.marts.int_latest_measurement
WHERE origin = 'observed' AND kind = 'river_water_level'
ORDER BY source, site, series_id, event_time;
