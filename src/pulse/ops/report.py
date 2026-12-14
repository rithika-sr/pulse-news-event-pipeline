"""Print a Markdown report of the lake's current state, queried through Trino.

Used to produce the numbers in the README's Results section.
"""

from __future__ import annotations

import logging

SECTIONS: dict[str, str] = {
    "Rows per layer": """
        SELECT 'ods.user_events' AS table_name, count(*) AS row_count FROM lake.ods.user_events
        UNION ALL SELECT 'dwd.fct_user_event', count(*) FROM lake.dwd.fct_user_event
        UNION ALL SELECT 'dwd.quarantine_user_event', count(*) FROM lake.dwd.quarantine_user_event
        UNION ALL SELECT 'dwd.dim_user', count(*) FROM lake.dwd.dim_user
        UNION ALL SELECT 'dwd.dim_article', count(*) FROM lake.dwd.dim_article
        UNION ALL SELECT 'dws.article_engagement_daily', count(*)
                  FROM lake.dws.article_engagement_daily
        UNION ALL SELECT 'dws.user_features_daily', count(*) FROM lake.dws.user_features_daily
    """,
    "ODS duplicates removed in DWD": """
        SELECT count(*) AS ods_rows,
               count(DISTINCT event_id) AS distinct_event_ids,
               count(*) - count(DISTINCT event_id) AS duplicate_rows,
               round(100.0 * (count(*) - count(DISTINCT event_id)) / count(*), 3) AS duplicate_pct
        FROM lake.ods.user_events
    """,
    "Quarantine by reason": """
        SELECT reject_reason, count(*) AS rows_
        FROM lake.dwd.quarantine_user_event GROUP BY 1 ORDER BY 2 DESC
    """,
    "Daily engagement": """
        SELECT event_date, sum(impressions) AS impressions, sum(clicks) AS clicks,
               sum(reads) AS reads, sum(shares) AS shares,
               round(1.0 * sum(clicks) / sum(impressions), 4) AS ctr
        FROM lake.dws.article_engagement_daily GROUP BY 1 ORDER BY 1
    """,
    "Data quality results": """
        SELECT table_name, status, count(*) AS checks
        FROM lake.ops.dq_results GROUP BY 1, 2 ORDER BY 1, 2
    """,
    "Alerts": """
        SELECT severity, source, title, count(*) AS alerts
        FROM lake.ops.alerts GROUP BY 1, 2, 3 ORDER BY 4 DESC
    """,
    "ODS data files per day": """
        SELECT date(from_unixtime(partition.event_ts_hour * 3600)) AS day,
               count(*) AS data_files,
               round(avg(file_size_in_bytes) / 1024.0, 1) AS avg_file_kb
        FROM lake.ods."user_events$files" GROUP BY 1 ORDER BY 1
    """,
}


def _table(cols: list[str], rows: list) -> str:
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(str(v) for v in r) + " |" for r in rows]
    return "\n".join(lines)


def main() -> None:
    """Print every section as a Markdown table."""
    logging.basicConfig(level=logging.WARNING)
    from pulse.trino_client import connect

    for title, sql in SECTIONS.items():
        conn = connect()
        cur = conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description]
        conn.close()
        print(f"### {title}\n\n{_table(cols, rows)}\n")


if __name__ == "__main__":
    main()
