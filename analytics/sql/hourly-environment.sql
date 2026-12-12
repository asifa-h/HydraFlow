SELECT source, origin, site, kind, unit, date_trunc('hour', at_timezone(event_time,'UTC')) AS utc_hour,
       count(value) AS readings, min(value) AS minimum, avg(value) AS mean, max(value) AS maximum
FROM hydro.marts.int_latest_measurement
WHERE origin IN ('observed', 'forecast', 'reanalysis')
GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY 1, 2, 3, 4, 6;
