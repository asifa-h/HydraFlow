SELECT source, origin, count(*) AS revisions, max(received) AS last_received,
       date_diff('minute', max(received), current_timestamp) AS minutes_since_receipt,
       max(event_time) AS latest_valid_time,
       CASE WHEN origin = 'observed' THEN date_diff('minute', max(event_time), current_timestamp) END
           AS observed_age_minutes
FROM hydro.silver.measurements
GROUP BY source, origin ORDER BY source, origin;
