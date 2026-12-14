-- Top local stories per city yesterday, ranked by reads.
WITH ranked AS (
    SELECT e.event_date, e.article_city, a.title, e.category, e.reads, e.ctr,
           row_number() OVER (PARTITION BY e.article_city ORDER BY e.reads DESC) AS rnk
    FROM lake.dws.article_engagement_daily e
    JOIN lake.dwd.dim_article a USING (article_id)
    WHERE e.event_date = current_date - INTERVAL '1' DAY
      AND e.article_city <> 'national'
)
SELECT article_city, rnk, title, category, reads, round(ctr, 3) AS ctr
FROM ranked WHERE rnk <= 3
ORDER BY article_city, rnk;
