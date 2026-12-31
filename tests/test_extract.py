from datetime import datetime, timezone

import pandas as pd
import pytest

from pipeline.extract import METRICS, to_frame, upsert

NOW = datetime(2026, 12, 31, 17, 20, tzinfo=timezone.utc)


def payload(times, value=10.0):
    return {"hourly": {"time": times, **{m: [value] * len(times) for m in METRICS}}}


def test_one_row_per_hour_with_utc_timestamps():
    df = to_frame(payload(["2026-12-31T00:00", "2026-12-31T01:00"]), "pittsburgh", NOW)
    assert list(df["city_id"]) == ["pittsburgh", "pittsburgh"]
    assert str(df["observed_at"].dt.tz) == "UTC"
    assert df["pm2_5"].tolist() == [10.0, 10.0]


def test_drops_forecast_hours_after_ingestion_time():
    df = to_frame(payload(["2026-12-31T16:00", "2026-12-31T17:00", "2026-12-31T18:00"]), "x", NOW)
    assert df["observed_at"].dt.hour.tolist() == [16, 17]


def test_rejects_misaligned_arrays():
    bad = payload(["2026-12-31T00:00", "2026-12-31T01:00"])
    bad["hourly"]["pm2_5"] = [1.0]
    with pytest.raises(ValueError, match="different lengths"):
        to_frame(bad, "x", NOW)


def test_non_numeric_values_become_null():
    p = payload(["2026-12-31T00:00"])
    p["hourly"]["us_aqi"] = ["n/a"]
    assert to_frame(p, "x", NOW)["us_aqi"].isna().all()


def test_upsert_is_idempotent_and_newer_values_win(tmp_path):
    first = to_frame(payload(["2026-12-30T23:00", "2026-12-31T00:00"], 10.0), "pgh", NOW)
    assert upsert(first, tmp_path) == 2
    upsert(first, tmp_path)  # same data again: no duplicates
    revised = to_frame(payload(["2026-12-31T00:00"], 99.0), "pgh", NOW)
    upsert(revised, tmp_path)
    df = pd.concat(pd.read_parquet(p) for p in tmp_path.rglob("*.parquet"))
    assert len(df) == 2  # one row per hour across both monthly files
    assert df.set_index("observed_at")["pm2_5"].max() == 99.0
    assert {p.name for p in tmp_path.rglob("*.parquet")} == {"month=2026-12.parquet"}
