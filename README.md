# air-quality-pipeline

A scheduled data pipeline that tracks hourly air quality for 7 cities. It loads raw readings into a Parquet data lake, models them in DuckDB with dbt, checks the data, and publishes a dashboard. It grew out of [Mframapa](https://github.com/MaxIsAnything20/air-quality-app), my real-time air-quality app. Mframapa shows what the air is like right now. This pipeline keeps the history, so questions like "which city had the most unhealthy hours this month?" have an answer.

**Dashboard:** https://maxisanything20.github.io/air-quality-pipeline/

```mermaid
flowchart LR
    A[Open-Meteo Air Quality API] -->|extract.py<br/>retries, backoff| B[(Raw layer<br/>Parquet per city per month)]
    B -->|dbt build| C[Staging<br/>types, dedupe, UTC]
    C --> D[Marts<br/>fct_air_quality_hourly<br/>fct_city_daily<br/>city_scorecard]
    D -->|quality.py| E{Freshness, completeness,<br/>ingest health, volume}
    D -->|dashboard.py| F[docs/index.html<br/>GitHub Pages]
    G[GitHub Actions<br/>every 3 hours] -.runs.-> A
```

## What it does

| Stage | Code | Details |
|---|---|---|
| Schedule | `.github/workflows/pipeline.yml` | Runs every 3 hours, on manual dispatch (with a backfill size), and on pushes and PRs |
| Extract and load | `pipeline/extract.py` | Pulls PM2.5, PM10, ozone, NO₂ and US AQI per city. Retries 429s and 5xx errors with exponential backoff, and keeps going if one city fails. Writes monthly Parquet partitions. Logs every run to `ingest_runs.parquet`. |
| Idempotent upserts | `upsert()` | Each run re-pulls the last 3 days, because the API revises recent hours. Rows are merged on `(city_id, observed_at)` and the newest value wins, so reruns never duplicate data. |
| Transform | `transform/` (dbt + DuckDB) | Staging casts types and keeps one row per city-hour. Marts add EPA AQI categories, daily rollups with a completeness score, and a 30-day city scorecard. |
| Tests | dbt (15) + pytest (5) | Keys and relationships, accepted AQI categories, one row per city-hour, physically possible ranges, at most 24 hours a day. Unit tests cover parsing, forecast filtering and idempotent upserts. |
| Data quality | `pipeline/quality.py` | Freshness (a reading in the last 6 h), yesterday's completeness (24/24 hours), ingest health and volume (the table never shrinks by more than 1%). A hard failure fails the run. |
| Serve | `pipeline/dashboard.py` | A static page with the scorecard, a daily PM2.5 chart and the latest quality results. GitHub Pages serves it. |

## Bugs the tests caught while building it

- **25-hour days.** The `at most 24 hours a day` test failed for every city on Nov 1. DuckDB picked up the machine's time zone (America/New_York), and casting UTC timestamps to dates in local time made the daylight-saving fall-back day 25 hours long. The fix computes dates explicitly in UTC and pins the warehouse session to UTC.
- **Data that looked complete but was a day old.** The freshness check failed on the first run because `forecast_days=0` stops at midnight. The pipeline now requests today, then drops any hour after the ingestion time, so forecast values never land in the history.

## Run it locally

```bash
pip install -r requirements.txt
python pipeline/extract.py --past-days 92   # backfill (API maximum is 92 days)
cd transform && dbt build --profiles-dir . && cd ..
python pipeline/quality.py
python pipeline/dashboard.py                # writes docs/index.html
python -m pytest -q tests
```

To track another city, add it to `pipeline/cities.yml`. The next run backfills it.

## Notes

- Open-Meteo values come from the CAMS atmospheric model, not ground monitors, so they're comparable across cities but smoother than sensor readings. Mframapa's EPA-corrected PurpleAir data covers the sensor side.
- The DuckDB file isn't committed. It's rebuilt from the Parquet lake on every run, so the lake is the source of truth and the warehouse can always be regenerated.
