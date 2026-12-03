# Trend Radar

[![ci](https://github.com/OJASGO1234/trend-radar/actions/workflows/ci.yml/badge.svg)](https://github.com/OJASGO1234/trend-radar/actions/workflows/ci.yml)

Trend Radar is an end-to-end data pipeline that tracks two live topics: how the internet is reacting to **GTA 6**, and what is trending in **AI**. Bluesky, Wikipedia and Hacker News are streamed through Kafka, YouTube is collected in a daily batch, everything lands in PostgreSQL, dbt models and tests it, and a React app lets you explore it or ask questions in plain English. It runs on an 8 GB Windows laptop: the full Docker stack used about 945 MiB of memory once settled.

![UI overview](docs/img/ui-overview.png)

## Architecture

```mermaid
flowchart LR
  subgraph Streaming
    B[Bluesky Jetstream<br/>WebSocket] --> P[Python producers<br/>keyword filter]
    W[Wikipedia<br/>EventStreams SSE] --> P
    H[Hacker News<br/>polled API] --> P
    P --> K[(Kafka<br/>KRaft, 1 broker)]
    K --> S[db_sink consumer<br/>batched, idempotent]
  end
  Y[YouTube Data API] --> C[Daily collector<br/>GitHub Actions]
  S --> DB[(PostgreSQL on Neon)]
  C --> DB
  A[Airflow] -->|freshness, build, tests| D[dbt]
  D <--> DB
  DB -->|read-only role| API[FastAPI<br/>Text-to-SQL]
  LLM[Gemini] <--> API
  API --> UI[React UI behind nginx]
  P -. metrics .-> M[Prometheus + Grafana]
  S -. metrics .-> M
```

## Why each tool

| Tool | Why it is here |
|---|---|
| Kafka (KRaft) | Decouples three bursty producers from the database writer, allows replay, and lets new consumers attach without touching producers |
| PostgreSQL (Neon) | One SQL store for raw and modelled data; serverless, so it uses no laptop RAM |
| GitHub Actions | Free scheduler for the daily YouTube collector, plus CI and image publishing |
| Airflow | Runs freshness checks and dbt with dependencies and retries |
| dbt | Versioned, tested SQL models from raw to staging to marts |
| Prometheus + Grafana | Pipeline health: events per second, consumer lag, errors |
| FastAPI + React | A small API and UI over the marts, including English-to-SQL |
| Docker Compose | The whole system starts with one command, with memory limits and healthchecks |

## Measured results

| What | Result |
|---|---|
| Bluesky latency, source to producer | p50 0.26 s, p95 0.49 s |
| Share of events kept by the keyword filter | Bluesky 0.28%, Hacker News 7.4%, Wikipedia 0.007% (titles only) |
| Replay test (consumer offsets reset to the start) | 6,465 events re-read, 0 duplicate rows, 0 loss |
| dbt | 10 models, 39 data tests |
| Python tests | 63 (SQL validator and producer checkpoint logic) |
| Text-to-SQL eval | 12/15 (80%), compared on query results, not SQL text |
| Memory, full Docker stack | about 945 MiB across 9 running containers |

Latency and kept ratios come from one measurement session on a laptop, not a long-run benchmark. Hacker News and Wikipedia were catching up on a backlog during that session, so their latency is not quoted.

## Design notes

- **At-least-once delivery.** The consumer commits Kafka offsets only after the database commit. The primary key `(source, event_id)` with `ON CONFLICT DO NOTHING` makes replays harmless.
- **Producers resume safely.** A cursor moves forward only after Kafka has confirmed every event before it.
- **Filter before storing.** Irrelevant events are dropped in the producer to stay inside the database free tier.
- **The LLM is not trusted.** Generated SQL must pass a parser-based validator (one `SELECT`, allowed tables only, row limit) and runs as a read-only role with a statement timeout. Only the question and the table schema are sent to the model.

## Incidents

| What happened | Impact | What handled it or caught it |
|---|---|---|
| The laptop's network froze for about 2 minutes; the consumer was dropped from its group and rejoined | The last batch was read again: **60 duplicates** | The primary key absorbed all of them. **0 loss** |
| PowerShell added an invisible byte-order mark when setting a GitHub secret | The collector could not parse the connection string | The run log showed the odd character in front of the URL; the secret was set again without it |
| The database password was rotated but the GitHub secret was not updated | The daily collector **failed for about 6 days** | Found through the freshness status on the dashboard. Lesson: a failing job needs an alert, not just a page someone has to open |
| After that gap, a dbt test on falling view counts failed: one live stream had lost 0.53% of its views across 6 days | `dbt build` reported **1 error** (48 passed), though the drop looked like a normal YouTube correction | The data test caught it. Its 0.5% tolerance now applies per day between snapshots, so daily checks are unchanged |

## Quickstart

Needs Docker Desktop, Python 3.12, a free [Neon](https://neon.tech) database, a YouTube Data API key and a Gemini API key. Commands are PowerShell.

```powershell
git clone https://github.com/OJASGO1234/trend-radar.git; cd trend-radar
Copy-Item .env.example .env        # then fill in DATABASE_URL, YOUTUBE_API_KEY, GEMINI_API_KEY

# one-time database setup
py -3.12 -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt -r requirements-api.txt -r requirements-dbt.txt
python scripts/apply_schema.py
python -m collectors.youtube.collect_gta
python -m scripts.dbt_cli build
python -m scripts.create_readonly_role   # writes DATABASE_URL_READONLY into .env

# run everything
docker compose --env-file .env -f infra/docker-compose.app.yml up -d --build --wait
```

| URL | What |
|---|---|
| http://localhost:8081 | App (Overview and Ask) |
| http://localhost:3000 | Grafana |
| http://localhost:9090 | Prometheus |

Stop with `docker compose --env-file .env -f infra/docker-compose.app.yml down`. Run `python -m scripts.dbt_cli build` again to refresh the charts with newly streamed data.

For development, `scripts/run_stream.ps1` and `scripts/run_app.ps1` run the Python processes on the host instead, and `scripts/run_airflow.ps1` runs Airflow. Do not run these alongside the app stack: they share ports, and 8 GB of RAM is not much.

## Screenshots

| Grafana | Ask page |
|---|---|
| ![Grafana](docs/img/grafana.png) | ![Ask](docs/img/ui-ask.png) |

![Airflow DAG](docs/img/airflow.png)

## Project layout

```
collectors/youtube/   daily GTA 6 collector
streaming/            producers, db_sink consumer, shared code
sql/                  raw schema and migrations
dbt/                  staging views, mart tables, tests
airflow/dags/         freshness check, dbt build, row counts
api/                  FastAPI, Text-to-SQL, SQL validator, eval set
web/                  React + TypeScript UI, nginx config
infra/                Compose files, Dockerfiles, Prometheus, Grafana
.github/workflows/    ci.yml, yt_daily.yml
docs/                 demo script and learning notes (Hinglish)
```

CI lints, tests, parses dbt, builds the UI and builds all four images on every push and pull request. Pushes to `main` also publish them to `ghcr.io/ojasgo1234/trend-radar-{api,producers,db-sink,web}`, tagged with the commit SHA and `latest`.

## Known limitations

- One Kafka broker with replication factor 1: no fault tolerance for the broker or its disk.
- Streaming runs only while the laptop is on, so the history has gaps. Nothing is deployed publicly.
- The API has no authentication or rate limiting, and Grafana allows anonymous viewing. Ports are meant for local use.
- Alerts are defined in Prometheus but not sent anywhere.
- The keyword filter is simple text matching, and Wikipedia is matched on page titles only. Dropped events cannot be recovered.
- Spike detection (z-score) has not yet flagged a real spike on the data collected so far.
- Text-to-SQL depends on the Gemini free tier, which can be slow, overloaded or out of quota.
- Charts update when dbt runs, not continuously.

## What I would do next

1. Send alerts (collector failure, stale data, consumer lag) to email or chat.
2. Deploy with Helm on k3d, then a small cloud VM.
3. Add LLM enrichment (sentiment, topic) as a second Kafka consumer.
4. Grow the Text-to-SQL eval set and keep a held-out split.
5. Add integration tests that run Kafka and Postgres in CI.
