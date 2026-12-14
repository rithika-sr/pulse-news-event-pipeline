-- Simple engagement segments from the latest user features.
SELECT
    CASE
        WHEN active_days_7d >= 5 THEN 'daily'
        WHEN active_days_7d >= 2 THEN 'weekly'
        WHEN days_since_last_active <= 27 THEN 'lapsing'
    END AS segment,
    count(*) AS users,
    round(avg(ctr_7d), 4) AS avg_ctr_7d,
    round(avg(read_seconds_7d) / 60.0, 1) AS avg_read_minutes_7d
FROM lake.dws.user_features_daily
WHERE feature_date = (SELECT max(feature_date) FROM lake.dws.user_features_daily)
GROUP BY 1
ORDER BY users DESC;
