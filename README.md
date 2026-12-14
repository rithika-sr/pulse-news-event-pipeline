# Pulse

**A real-time engagement data pipeline for a local-news app: Kafka → Spark Structured Streaming → Apache Iceberg, modeled as ODS / DWD / DWS layers, orchestrated by Airflow, with data quality gates, freshness monitoring and alerts you can query in Trino.**

[![CI](https://github.com/rithika-sr/pulse-news-event-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/rithika-sr/pulse-news-event-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![License](https://img.shields.io/badge/license-MIT-green)

> All data in this project is **synthetic**. Users, articles and events come from a seeded generator, not from real people or real traffic.

---

## Contents

- [Why this exists](#why-this-exists)
- [Architecture](#architecture)
- [Data model](#data-model)
- [Tech stack](#tech-stack)
- [Quickstart](#quickstart)
- [Results](#results)
- [Design decisions and tradeoffs](#design-decisions-and-tradeoffs)
- [Data](#data)
- [Limitations and next steps](#limitations-and-next-steps)
- [Project structure](#project-structure)

---

## Why this exists

A news feed lives or dies on engagement data: which stories people see, click, read and share, and how each user's habits change day to day. That data arrives as a high-volume, messy event stream. Retries cause duplicates, some events arrive late, and some are malformed. Downstream teams (ranking, recommendations, editorial, analytics) need it as clean, trustworthy tables that are fresh within minutes.

Pulse is a small but complete version of that platform. It runs on a laptop and covers every step: ingesting the stream, layering the warehouse, computing daily aggregates and user features, running idempotent backfills, checking quality, monitoring freshness, and alerting when something breaks.

---

## Architecture

```mermaid
flowchart LR
    subgraph Ingest
        GEN["Event generator<br/>(Python, Faker, seeded)"]
        K[("Kafka<br/>topic user_events<br/>6 partitions, key = user_id")]
        SS["Spark Structured Streaming<br/>30 s micro-batches"]
    end

    subgraph Lake["Iceberg lakehouse (S3 API · MinIO locally)"]
        ODS[("ODS<br/>ods.user_events<br/>raw, hourly partitions")]
        DWD[("DWD<br/>fct_user_event · dim_user · dim_article<br/>+ quarantine")]
        DWS[("DWS<br/>article_engagement_daily<br/>user_features_daily")]
        OPS[("ops<br/>dq_results · alerts")]
    end

    subgraph Orchestration["Airflow (LocalExecutor)"]
        H["pulse_hourly<br/>freshness SLA · provisional DWD"]
        D["pulse_daily<br/>DWD → DQ → DWS → DQ → maintenance"]
        B["pulse_backfill<br/>any date range, same gates"]
    end

    CAT[("Iceberg JDBC catalog<br/>(Postgres)")]
    T["Trino<br/>ad hoc SQL"]
    WH["Webhook<br/>(optional, Slack-style)"]

    GEN --> K --> SS --> ODS
    D -- PySpark --> DWD --> DWS
    B -- PySpark --> DWD
    H -- Trino --> ODS
    D -. results .-> OPS
    H -. results .-> OPS
    OPS -. alert .-> WH
    T --- ODS & DWD & DWS & OPS
    CAT --- Lake
```

### Components

| Component | What it does | Where |
|---|---|---|
| **Event generator** | Simulates app sessions (impression → click → read → share) for 50K users and 5K articles. Adds the messiness real streams have: ~0.5% duplicate `event_id`s (producer retries), late arrivals, and optional malformed events. It is deterministic per seed and per day, so replays are reproducible. | `src/pulse/generator/` |
| **Kafka** | Topic `user_events` with 6 partitions, keyed by `user_id`, so each user's events stay in order within one partition. | `docker-compose.yml` |
| **Streaming ingest** | Spark Structured Streaming reads Kafka and appends to `ods.user_events` every 30 s. It keeps the Kafka partition and offset for lineage. A message that fails to parse is stored with its raw payload instead of being dropped. | `src/pulse/streaming/ods_stream.py` |
| **DWD build** | PySpark job: validates each row against the event contract (failures go to a quarantine table with a reason), dedupes by `event_id`, and sessionizes with a 30-minute inactivity gap. | `src/pulse/transforms/dwd.py`, `src/pulse/jobs/build_dwd.py` |
| **DWS build** | PySpark job: daily article funnel metrics, plus 1/7/28-day user-level features (activity, CTR, read time, sessions, category affinity). | `src/pulse/transforms/dws.py`, `src/pulse/jobs/build_dws.py` |
| **Data quality** | Checks for row counts, nulls, uniqueness, accepted values, schema contracts, quarantine rate, completeness against ODS, orphan keys, and DWS-to-DWD reconciliation. Results go to `ops.dq_results`; a failing check alerts and blocks the downstream tasks. | `src/pulse/quality/` |
| **Freshness monitor** | Runs hourly through Trino. Measures how old the newest event is (the SLA), how long since anything was ingested, and p95 end-to-end latency. | `src/pulse/quality/freshness.py` |
| **Alerting** | Every alert is inserted into `ops.alerts` (queryable in Trino) and optionally posted to a webhook. Airflow task failures alert through a failure callback. | `src/pulse/alerting.py` |
| **Maintenance** | Compacts the small files streaming leaves behind once a day is closed, expires old snapshots, and rewrites manifests. | `src/pulse/jobs/maintenance.py` |
| **Trino** | Ad hoc SQL over every layer, using the same Iceberg catalog Spark writes to. | `docker/trino/`, `sql/trino/` |

### Orchestration

```mermaid
flowchart LR
    subgraph pulse_daily ["pulse_daily · 03:15 UTC · builds yesterday"]
        a[build_dwd] --> b{dq_dwd} --> c[build_dws] --> d{dq_dws} --> e[maintain_tables]
    end
    subgraph pulse_hourly ["pulse_hourly · :05 every hour"]
        f{check_freshness}
        g[build_dwd_today]
    end
    subgraph pulse_backfill ["pulse_backfill · manual · params start, end"]
        h[build_dwd] --> i{dq_dwd} --> j[build_dws] --> k{dq_dws}
    end
```

- **Daily** runs at 03:15 UTC. By then the 2-hour late-arrival window for yesterday has closed, so the day it builds is final.
- **Hourly** keeps today's DWD at most an hour behind and checks the freshness SLA. The two tasks are independent, because stale data is still worth processing.
- **Backfill** rebuilds any `[start, end)` range with the same jobs and gates. Every job overwrites exactly its date range, so a backfill gives the same result as the daily runs, and running it twice changes nothing.
- **Quality gates** (`dq_*`) run in-process and never retry. A failed check raises `DataQualityError`, which sends one specific alert. The generic failure callback recognizes that error and stays quiet, so one problem pages once.

---

## Data model

| Layer | Table | Grain | Partitioning | Notes |
|---|---|---|---|---|
| ODS | `ods.user_events` | one row per Kafka message | `hours(event_ts)` | Append-only, faithful to what arrived (duplicates included); `kafka_partition`, `kafka_offset` and `ingest_ts` for lineage |
| DWD | `dwd.fct_user_event` | one row per unique event | `event_date` | Validated, deduped, with `session_id` and `session_seq` |
| DWD | `dwd.quarantine_user_event` | one row per rejected message | `event_date` | `reject_reason`, plus `raw_payload` when the message could not be parsed |
| DWD | `dwd.dim_user`, `dwd.dim_article` | one row per user / article | — | Seeded from the same catalog the generator uses |
| DWS | `dws.article_engagement_daily` | article × day | `event_date` | impressions, clicks, reads, shares, unique users, CTR, read rate, dwell time |
| DWS | `dws.user_features_daily` | user × day | `feature_date` | `events_1d`, `impressions/clicks/reads_7d`, `ctr_7d`, `read_seconds_7d`, `sessions_7d`, `avg_session_minutes_7d`, `active_days_7d/28d`, `days_since_last_active`, `top_category_28d`, `category_affinity_28d` (map) |
| ops | `ops.dq_results` | one row per check per run | `days(checked_at)` | status `pass` / `warn` / `fail`, observed value, threshold |
| ops | `ops.alerts` | one row per alert | `days(alert_ts)` | severity, source, title, JSON details |

**User features in one pass.** Each user-day activity row is copied onto every feature date whose 28-day window contains it, then grouped by `(feature_date, user_id)`. A whole backfill range is computed in one Spark job, instead of one pass per day.

---

## Tech stack

| Area | Tools |
|---|---|
| Streaming | Apache Kafka 4.4 (KRaft), Spark 3.5 Structured Streaming |
| Batch | PySpark 3.5 |
| Table format | Apache Iceberg 1.10 (format v2, zstd Parquet), JDBC catalog on Postgres |
| Object storage | S3 API through Iceberg `S3FileIO`; MinIO locally |
| Orchestration | Apache Airflow 3.4 (LocalExecutor) |
| Query | Trino 484 |
| Infra | Docker Compose |
| Quality and tooling | pytest, ruff, black, pre-commit, GitHub Actions |

---

## Quickstart

**Prerequisites:** Docker with at least ~8 GB of memory available to containers, and `make`. Running the tests locally also needs [uv](https://docs.astral.sh/uv/) and Java 17.

```bash
git clone https://github.com/rithika-sr/pulse-news-event-pipeline.git
cd pulse-news-event-pipeline

make up     # build the runtime image, start Kafka, MinIO, Postgres, Trino, Airflow
make data   # create tables, seed dimensions, replay the last 3 days (~1M events) into Kafka
make run    # stream into ODS, wait until it has every Kafka message, backfill DWD/DWS, enable schedules
```

Then explore:

```bash
make report                                   # layer counts, duplicates, DQ results, alerts (Markdown)
make query Q=sql/trino/top_articles_by_city.sql
make query Q=sql/trino/data_health.sql
make trino                                    # interactive SQL shell
make live                                     # stream real-time events at 100/s for an hour
make faults                                   # 2 minutes of malformed events, to trip the quality gates
make backfill START=2026-12-10 END=2026-12-13
```

| UI | URL |
|---|---|
| Airflow | http://localhost:8088 (local dev: no login) |
| MinIO console | http://localhost:9001 (`pulse` / `pulse-secret-key`) |
| Trino | http://localhost:8080 |

**Tests**

```bash
make setup      # uv venv + pre-commit hooks
make lint
make test       # 36 unit tests: generator, stream parsing, DWD/DWS transforms, checks, alerting
make smoke      # end to end on the fixture: seed → ODS → DWD → DWS → DQ, plus an idempotency check
make test-dags  # DAG integrity tests inside the Airflow image
```

`make down` stops everything and keeps the data. `make reset` also deletes the volumes (it asks first).

---

## Results

All numbers below were measured on an Apple Silicon laptop (16 GB RAM, Docker via Colima with 6 CPUs and 10 GB). They come from a fresh clone running `make up && make data && make run`, followed by the live and failure scenarios described. The data is synthetic.

### Ingest and streaming

| Measurement | Result | How |
|---|---|---|
| Replay into Kafka | **1,005,797 events in 114.1 s (8,819 events/s)**, 0 delivery errors | `make data`: one Python producer, lz4, idempotent, `acks=all` |
| Streaming throughput (backlog) | **200K-row micro-batches committed in 1.0–1.8 s** (113K–193K rows/s processed) | Spark progress listener while draining the replay backlog (`make logs`) |
| Backlog drained | ~1M messages in ODS **134 s** after the stream container started (includes JVM start) | `make run` compares Kafka watermarks with the ODS row count |
| No loss | ODS row count equal to messages produced (1,002,971 of 1,002,971 in a separate run) | Trino count vs generator total |
| Live end-to-end latency (`ingest_ts − event_ts`) | **p50 16.0 s · p95 29.5 s · p99 30.7 s** over 33,954 events | `make live` at 100 events/s with a 30 s trigger; the 1% of events the generator deliberately makes late are excluded |
| Live freshness (newest event vs now) | **0.48 min** behind | `sql/trino/freshness.sql` during the live run |

The latency is almost exactly the trigger interval: an event waits, on average, half a trigger before its micro-batch commits. Shortening the trigger lowers latency, at the cost of more and smaller files and commits.

### Batch, backfill and maintenance

| Run | build_dwd | dq_dwd | build_dws | dq_dws | maintenance |
|---|---|---|---|---|---|
| Backfill, 3 days (~1M events) | 19.1 s | 12.9 s | 9.8 s | 8.3 s | — |
| Scheduled daily run, 1 day | 15.1 s | 9.6 s | 8.3 s | 7.5 s | 11.9 s |

Durations come from the Airflow REST API. Each includes Spark JVM start-up (a few seconds per task).

| Measurement | Result |
|---|---|
| Duplicates in ODS (producer retries) | 4,953 of 1,005,391 rows (0.49%) for the 3 replayed days; **DWD rows = 1,000,438 = distinct `event_id`s** |
| DWS reconciliation | impressions, clicks and reads in `article_engagement_daily` match `fct_user_event` exactly on every day |
| Idempotency | Rebuilding DWD + DWS for the same range leaves row counts, session ids and feature sums unchanged (asserted in `tests/test_smoke.py`) |
| Compaction | One day of ODS: **156 → 24 data files** (avg 67 KB → 424 KB, one file per hour partition) |

### Daily engagement (synthetic)

| event_date | impressions | clicks | reads | shares | CTR |
|---|---|---|---|---|---|
| 2026-12-11 | 279,221 | 30,291 | 21,168 | 1,075 | 10.85% |
| 2026-12-12 | 280,159 | 30,677 | 21,459 | 1,114 | 10.95% |
| 2026-12-13 | 281,730 | 30,944 | 21,529 | 1,071 | 10.98% |

### Failure scenarios (what the alerts actually caught)

| Scenario | What happened | Alert in `ops.alerts` |
|---|---|---|
| **Bad data:** 2 minutes of events with 30% missing `user_id` | 1,308 rows quarantined (`missing_user_id`). Quarantine rate 5.63% (1,308 / 23,218) breached the 5% limit. `dq_dwd` failed and `build_dws` / `dq_dws` were skipped (`upstream_failed`), so bad data never reached DWS | `critical · dq:dwd · 2 failed, 0 warning checks` |
| **Stale data:** replayed history checked against wall-clock time | `event_freshness_minutes` = 189.4 (fail), while `ingest_staleness_minutes` = 1.2 (pass): the data was old but the pipeline was alive. Having both signals tells those two cases apart | `critical · freshness:ods.user_events · freshness SLA (15 min) breached` |
| **Stalled stream:** streaming container stopped while the generator kept producing | After 20 minutes: `event_freshness_minutes` = 20.8 and `ingest_staleness_minutes` = 20.8 (both fail), 0 rows ingested in the last 15 min. After the stream restarted, the next check passed (the Trino query takes 1.7 s) | `critical · freshness:ods.user_events · freshness SLA (15 min) breached` |
| **Broken task:** backfill triggered with `end` before `start` | `build_dwd` exited non-zero on both tries; the failure callback fired | `critical · airflow:pulse_backfill.build_dwd · task failed: AirflowException` (with run id, try number, error) |

**Scheduled daily run:** DWD → quality gate → DWS → quality gate → maintenance, all green.

![Airflow: scheduled pulse_daily run](docs/airflow-daily-run.png)

**Bad-data run:** `dq_dwd` fails on the quarantine rate, and the DWS tasks never start. This screenshot predates the change that stopped quality gates from retrying, which is why it shows try 2.

![Airflow: the quality gate stopping a backfill](docs/airflow-dq-gate.png)

---

## Design decisions and tradeoffs

- **Keep ODS raw and dedupe in DWD.** ODS is a faithful record of what arrived, duplicates and malformed messages included, so any bug downstream can be replayed from it. Exactly-once delivery from Kafka to ODS comes from the Iceberg sink plus checkpointed offsets. Producer-side duplicates still exist, so `event_id` dedupe in DWD is what makes counts correct.
- **Idempotency through overwrite-by-filter, not append.** Every batch job replaces exactly its `[start, end)` date range (`writeTo(...).overwrite(condition)`). Re-runs, retries and backfills converge to the same state, including for a day that ends up empty, which a dynamic partition overwrite would silently leave stale.
- **Sessions are cut at midnight UTC.** That costs a small amount of accuracy for the rare session that spans midnight. In return every day is independent: reprocessing Tuesday can never change Monday's session ids, and backfills match daily runs.
- **Quality checks gate the next layer.** A failing check raises before DWS builds, so dashboards and features keep yesterday's good data instead of today's bad data. Checks that only matter at scale (quarantine rate) have a warn threshold below the fail threshold, so drift is visible before it blocks anything.
- **Spark in local mode inside the Airflow and streaming containers.** At this data size a Spark cluster only adds memory pressure on a laptop. Moving to a cluster (or EMR / Dataproc) is a `spark.master` change, plus shipping the same image.
- **One Iceberg JDBC catalog for Spark and Trino.** Both engines see the same tables and snapshots with no Hive Metastore to run. Streaming checkpoints sit on a local volume rather than S3, which avoids pulling in the Hadoop S3A stack; in a cloud deployment they would move to object storage.

---

## Data

| Source | Description | License |
|---|---|---|
| Synthetic event generator (`src/pulse/generator/`) | 50,000 users, 5,000 articles in 6 categories (news, events, jobs, safety, sports, weather) across 12 US metros plus national. Sessions follow a diurnal curve; activity is lognormal across users; click-through depends on each user's category preferences. Default ~330K events per simulated day | Generated by this project (MIT) |
| `tests/fixtures/events_sample.jsonl` | 467 synthetic events with duplicates, missing user ids and invalid event types, used by CI | Generated by this project (MIT) |

Article titles are random Faker sentences. No real users, articles or traffic are used anywhere.

---

## Limitations and next steps

**Limitations**

- Runs on one machine. Kafka has one broker and replication factor 1, and Spark runs in local mode. Throughput numbers describe this setup, not a cluster.
- Tested end to end on MinIO through the S3 API. The code uses Iceberg's `S3FileIO`, so pointing it at AWS S3 is a configuration change (`S3_ENDPOINT`, credentials, bucket), but that has not been run here.
- Live-mode latency is bounded below by the 30 s trigger; there is no sub-second path.
- User features are recomputed from DWD for each run's 28-day window. That is fine at this size, but at scale they would be maintained incrementally.
- Alerts have no deduplication or escalation policy. Each failure writes one row and sends one webhook.

**At much larger scale (tens of millions of monthly users), I would change:**

1. **Kafka:** a multi-broker cluster with RF 3, more partitions sized to consumer throughput, a schema registry (Avro or Protobuf) instead of JSON, and topic-level lag alerts.
2. **Streaming:** run on a cluster, with checkpoints on object storage, a shorter trigger for the freshest consumers, and continuous compaction (or Iceberg's `write.target-file-size-bytes` with a distribution mode) instead of a daily rewrite.
3. **Features:** incremental daily aggregates (yesterday's 28-day state + today − day 29) instead of re-reading 28 days, and a sorted / bucketed DWD on `user_id` to cut shuffle.
4. **Storage tiering:** expire ODS after the replay window and move older partitions to a cheaper storage class. Iceberg snapshot expiry and orphan-file cleanup would run on a schedule per table.
5. **Quality:** anomaly-based thresholds (volume and CTR versus a trailing baseline) on top of the fixed ones, plus data contracts enforced at the producer.
6. **Catalog:** a REST catalog (or Glue / Nessie) for multi-engine access control.

---

## Project structure

```
pulse-news-event-pipeline/
├── dags/                     # Airflow: pulse_daily, pulse_hourly, pulse_backfill
├── docker/                   # runtime image (Airflow + PySpark + Iceberg/Kafka jars), Trino and Postgres config
├── docs/                     # screenshots
├── sql/trino/                # example analytics and data health queries
├── src/pulse/
│   ├── config/               # defaults.yaml (pipeline behaviour) + env-based settings
│   ├── generator/            # synthetic users, articles, sessions; Kafka producer; CLI
│   ├── streaming/            # Kafka -> ODS Structured Streaming job
│   ├── transforms/           # pure DataFrame logic: dwd.py, dws.py
│   ├── jobs/                 # CLIs Airflow runs: seed_dims, build_dwd, build_dws, maintenance
│   ├── quality/              # checks, suites, freshness monitor, runner
│   ├── ops/                  # wait_for_stream, report
│   ├── alerting.py           # ops.alerts + webhook + Airflow failure callback
│   ├── spark.py              # SparkSession with the Iceberg catalog
│   └── tables.py             # DDL for every layer
├── tests/                    # unit, smoke (end to end) and DAG integrity tests + fixture
├── docker-compose.yml
├── Makefile
└── pyproject.toml
```

---

## License

[MIT](LICENSE)
