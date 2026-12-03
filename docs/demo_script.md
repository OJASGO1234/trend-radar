# Demo video script (3 minutes)

## Before recording

- Stop Airflow and the host scripts. Start the stack: `docker compose --env-file .env -f infra/docker-compose.app.yml up -d --build --wait`
- Let it run 15 minutes so Grafana has lines to show, then run `python -m scripts.dbt_cli build` so the charts include new data.
- Ask one question to check Gemini is responding. Keep a screenshot of a good answer as a backup. The free tier has a small quota, so do not rehearse the Ask page repeatedly.
- Open tabs: README, http://localhost:8081, http://localhost:3000, the GitHub Actions page. Have the Airflow screenshot ready (Airflow is not run during the demo, to save RAM).
- Close `.env` and anything else that shows keys or the database URL.

## Scenes

| Time | Show | Say |
|---|---|---|
| 0:00–0:20 | README title and first paragraph | "This is Trend Radar. It tracks how the internet reacts to GTA 6 and what is trending in AI. I built it end to end, and it runs on an 8 GB laptop." |
| 0:20–0:45 | The architecture diagram | "Three live sources, Bluesky, Wikipedia and Hacker News, are filtered by keyword and sent to Kafka. A consumer writes them to Postgres. YouTube is collected daily by GitHub Actions. dbt models the data, and FastAPI and React sit on top." |
| 0:45–1:05 | Terminal: `docker compose ... ps`, then `docker stats --no-stream` | "One command starts the whole system. Every container has a memory limit and a healthcheck, and services wait for what they depend on. It sits at around 1 GB." |
| 1:05–1:35 | Grafana dashboard: events per second, kept ratio, consumer lag | "Bluesky sends the most, and only about 0.3% matches my keywords, so I filter before storing. Consumer lag near zero means the writer is keeping up. Median Bluesky latency to my producer measured 0.26 seconds." |
| 1:35–1:55 | Terminal or diagram: Kafka to db_sink to Postgres | "Offsets are committed only after the database commit, so a crash means re-reading, never losing. A primary key turns re-reads into no-ops. I tested it by replaying 6,465 events: zero duplicate rows, zero loss." |
| 1:55–2:15 | UI Overview: status tiles, video table, mentions chart | "The status tiles matter. My collector once failed for six days after a password rotation, and this freshness status is how I noticed." |
| 2:15–2:40 | UI Ask: type "Which AI keywords are mentioned most?", open the SQL | "Plain English becomes SQL. I do not trust the model: the query is parsed and validated, only one SELECT on approved tables, and it runs as a read-only user. On my 15-question eval it scores 12." |
| 2:40–2:50 | Airflow screenshot | "Airflow checks freshness, then runs dbt: 10 models and 39 tests." |
| 2:50–3:00 | GitHub Actions: a green CI run | "Every push is linted, tested and built, and main publishes images to GitHub's registry. Next I would add alerting and deploy it. Thanks." |
