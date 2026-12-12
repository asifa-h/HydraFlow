-- Compare each UTC hour with the preceding available hour from the archived reanalysis.
WITH hourly AS (
    SELECT source, site, kind, unit, date_trunc('hour', at_timezone(event_time,'UTC')) AS hour_utc,
           avg(value) AS reading
    FROM hydro.marts.int_latest_measurement WHERE origin = 'reanalysis'
    GROUP BY 1, 2, 3, 4, 5
)
SELECT source, site, kind, unit, hour_utc, reading,
       lag(hour_utc) OVER series AS previous_sample_hour,
       reading - lag(reading) OVER series AS change_since_previous_sample
FROM hourly
WINDOW series AS (PARTITION BY source, site, kind, unit ORDER BY hour_utc)
ORDER BY source, site, kind, hour_utc;
