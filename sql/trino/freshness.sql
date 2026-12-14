-- How far behind real time is the newest queryable event? (the freshness SLA metric)
SELECT
    max(event_ts) AS newest_event,
    round(date_diff('millisecond', max(event_ts), current_timestamp) / 60000.0, 2) AS minutes_behind,
    round(approx_percentile(date_diff('millisecond', event_ts, ingest_ts) / 1000.0, 0.95), 1)
        AS p95_latency_seconds
FROM lake.ods.user_events
WHERE event_ts > current_timestamp - INTERVAL '1' HOUR;
