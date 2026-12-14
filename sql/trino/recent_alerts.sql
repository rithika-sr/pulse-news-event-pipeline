-- Alerts from the last 24 hours.
SELECT alert_ts, severity, source, title, json_extract_scalar(details, '$.run_id') AS run_id
FROM lake.ops.alerts
WHERE alert_ts > current_timestamp - INTERVAL '1' DAY
ORDER BY alert_ts DESC;
