-- Latest result per check, failures and warnings first.
SELECT table_name, partition_key, check_name, status, observed, threshold, message, checked_at
FROM (
    SELECT *, row_number() OVER (
        PARTITION BY table_name, partition_key, check_name ORDER BY checked_at DESC) AS rn
    FROM lake.ops.dq_results
)
WHERE rn = 1
ORDER BY CASE status WHEN 'fail' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END, checked_at DESC
LIMIT 50;
