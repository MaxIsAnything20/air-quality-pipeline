"""Extract hourly air-quality readings from the Open-Meteo Air Quality API and
load them into the raw layer: one Parquet file per city per month under
data/lake/raw/air_quality_hourly/.

The load is idempotent. Re-running a day replaces those hours instead of
duplicating them, so the scheduled job can safely re-pull the last few days
(Open-Meteo revises recent hours as better model runs arrive).
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
import yaml

ROOT = Path(__file__).resolve().parents[1]
LAKE = ROOT / "data" / "lake" / "raw" / "air_quality_hourly"
RUNS = ROOT / "data" / "lake" / "raw" / "ingest_runs.parquet"
API = "https://air-quality-api.open-meteo.com/v1/air-quality"
METRICS = ["pm2_5", "pm10", "ozone", "nitrogen_dioxide", "us_aqi"]
COLUMNS = ["city_id", "observed_at", *METRICS, "ingested_at"]


def load_cities(path: Path = ROOT / "pipeline" / "cities.yml") -> list[dict]:
    return yaml.safe_load(path.read_text())["cities"]


def fetch(city: dict, past_days: int, session=None, retries: int = 4) -> dict:
    """Call the API with exponential backoff on 429/5xx and network errors."""
    session = session or requests.Session()
    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "hourly": ",".join(METRICS),
        "past_days": past_days,
        "forecast_days": 1,  # today, so the latest hours are included; future hours are dropped below
        "timezone": "UTC",
    }
    for attempt in range(retries):
        try:
            resp = session.get(API, params=params, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code not in (429, 500, 502, 503, 504):
                resp.raise_for_status()
        except requests.ConnectionError:
            if attempt == retries - 1:
                raise
        time.sleep(2 ** attempt)
    raise RuntimeError(f"{city['id']}: API still failing after {retries} attempts")


def to_frame(payload: dict, city_id: str, ingested_at: datetime) -> pd.DataFrame:
    """Turn the API's column-oriented JSON into one row per hour."""
    hourly = payload.get("hourly") or {}
    if "time" not in hourly:
        raise ValueError(f"{city_id}: response has no hourly.time field")
    lengths = {k: len(v) for k, v in hourly.items()}
    if len(set(lengths.values())) != 1:
        raise ValueError(f"{city_id}: hourly arrays have different lengths {lengths}")
    df = pd.DataFrame({m: hourly.get(m, [None] * len(hourly["time"])) for m in METRICS})
    df.insert(0, "observed_at", pd.to_datetime(hourly["time"], utc=True))
    df.insert(0, "city_id", city_id)
    df["ingested_at"] = pd.Timestamp(ingested_at)
    # forecast_days=1 also returns the rest of today as forecast values; keep observed hours only.
    df = df[df["observed_at"] <= pd.Timestamp(ingested_at).floor("h")]
    for m in METRICS:
        df[m] = pd.to_numeric(df[m], errors="coerce").astype("float64")
    return df[COLUMNS]


def upsert(new: pd.DataFrame, lake: Path = LAKE) -> int:
    """Merge rows into monthly Parquet partitions. New readings win on (city_id, observed_at)."""
    written = 0
    if new.empty:
        return 0
    new = new.assign(month=new["observed_at"].dt.strftime("%Y-%m"))
    for (city_id, month), part in new.groupby(["city_id", "month"]):
        path = lake / f"city={city_id}" / f"month={month}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        part = part.drop(columns="month")
        if path.exists():
            old = pd.read_parquet(path)
            part = pd.concat([old, part]).drop_duplicates(["city_id", "observed_at"], keep="last")
        part = part.sort_values("observed_at").reset_index(drop=True)
        part.to_parquet(path, index=False)
        written += len(part)
    return written


def log_run(rows: list[dict], path: Path = RUNS) -> None:
    df = pd.DataFrame(rows)
    if path.exists():
        df = pd.concat([pd.read_parquet(path), df], ignore_index=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


def write_cities(path: Path = ROOT / "data" / "lake" / "raw" / "cities.parquet") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(load_cities()).rename(columns={"id": "city_id"}).to_parquet(path, index=False)


def run(past_days: int) -> list[dict]:
    started = datetime.now(timezone.utc)
    write_cities()
    session = requests.Session()
    results = []
    for city in load_cities():
        record = {"run_started_at": started, "city_id": city["id"], "past_days": past_days}
        try:
            frame = to_frame(fetch(city, past_days, session), city["id"], started)
            upsert(frame)
            record.update(status="ok", rows=len(frame), error=None)
        except Exception as exc:  # keep going so one bad city doesn't block the others
            record.update(status="failed", rows=0, error=str(exc)[:300])
        results.append(record)
        print(json.dumps({k: str(v) for k, v in record.items()}))
    log_run(results)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--past-days", type=int, default=3, help="how many days back to (re)load; max 92")
    args = parser.parse_args()
    outcome = run(min(max(args.past_days, 1), 92))
    if all(r["status"] == "failed" for r in outcome):
        raise SystemExit("every city failed")
