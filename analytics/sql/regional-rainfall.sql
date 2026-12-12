-- Sampled station-hour readings, not an areal or district rainfall total.
SELECT state_name, district, date_trunc('day', at_timezone(event_time, 'UTC')) AS utc_day, unit,
       count(DISTINCT site) AS sampled_stations, count(value) AS readings,
       min(value) AS min_station_reading, avg(value) AS mean_station_reading,
       max(value) AS max_station_reading
FROM hydro.marts.int_latest_measurement
WHERE source = 'nwdp-rain' AND origin = 'observed' AND kind = 'rain' AND unit = 'mm'
GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3;
