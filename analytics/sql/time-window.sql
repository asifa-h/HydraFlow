SELECT source, origin, site, kind, unit, event_time, value,
       count(value) OVER trailing AS readings_in_six_hours,
       avg(value) OVER trailing AS six_hour_sample_mean
FROM hydro.marts.int_latest_measurement
WHERE kind IN ('temperature_2m','air_temperature') AND origin IN ('observed','reanalysis','forecast')
WINDOW trailing AS (
    PARTITION BY source, origin, site, kind, unit ORDER BY event_time
    RANGE BETWEEN INTERVAL '6' HOUR PRECEDING AND CURRENT ROW
)
ORDER BY source, site, kind, event_time;
