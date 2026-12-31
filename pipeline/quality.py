"""Data-quality checks that run after dbt, against the warehouse.

dbt tests cover structure (keys, ranges, categories). These checks cover the
things a scheduled pipeline gets wrong over time: data that stops arriving,
days with missing hours, and ingest runs that quietly fail. Results are written
to data/quality.json for the dashboard, and hard failures fail the job.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "warehouse.duckdb"
OUT = ROOT / "data" / "quality.json"
MAX_LAG_HOURS = 6


def run_checks(con, now: datetime) -> list[dict]:
    checks = []

    def add(name, status, detail):
        checks.append({"check": name, "status": status, "detail": detail})

    # 1. Freshness: every city has a reading within MAX_LAG_HOURS.
    rows = con.sql(
        "select city_id, max(observed_at) from fct_air_quality_hourly group by 1 order by 1"
    ).fetchall()
    stale = [(c, ts) for c, ts in rows if ts is None or now - ts > timedelta(hours=MAX_LAG_HOURS)]
    add(
        "freshness",
        # On pull requests no new data is pulled, so stale data is expected there.
        ("warn" if os.environ.get("GITHUB_EVENT_NAME") == "pull_request" else "fail") if stale else "pass",
        f"{len(stale)} of {len(rows)} cities have no reading in the last {MAX_LAG_HOURS} h"
        + (": " + ", ".join(c for c, _ in stale) if stale else ""),
    )

    # 2. Completeness: yesterday (UTC) should have all 24 hours for every city.
    yesterday = (now - timedelta(days=1)).date()
    gaps = con.execute(
        """select c.city_id, coalesce(d.hours_observed, 0)
           from dim_city c
           left join fct_city_daily d on d.city_id = c.city_id and d.observed_date = ?
           where coalesce(d.hours_observed, 0) < 24""",
        [yesterday],
    ).fetchall()
    add(
        "completeness",
        "warn" if gaps else "pass",
        f"{yesterday}: " + (", ".join(f"{c} {h}/24 h" for c, h in gaps) if gaps else "all cities have 24/24 hours"),
    )

    # 3. Ingest health: the latest run per city succeeded.
    failed = con.sql(
        """select city_id, error from (
               select *, row_number() over (partition by city_id order by run_started_at desc) rn
               from stg_ingest_runs) where rn = 1 and status <> 'ok'"""
    ).fetchall()
    add(
        "ingest",
        "fail" if failed else "pass",
        "latest run failed for " + ", ".join(c for c, _ in failed) if failed else "latest run succeeded for every city",
    )

    # 4. Volume: the warehouse never shrinks between runs by more than 1% (catches a bad overwrite).
    total = con.execute("select count(*) from fct_air_quality_hourly").fetchone()[0]
    previous = None
    if OUT.exists():
        previous = json.loads(OUT.read_text()).get("row_count")
    shrank = previous is not None and total < previous * 0.99
    add("volume", "fail" if shrank else "pass", f"{total:,} hourly rows" + (f" (was {previous:,})" if previous else ""))
    return checks, total


def main() -> int:
    now = datetime.now(timezone.utc)
    con = duckdb.connect(str(DB), read_only=True)
    con.sql("set TimeZone = 'UTC'")
    checks, total = run_checks(con, now)
    OUT.write_text(json.dumps({"checked_at": now.isoformat(timespec="seconds"), "row_count": total, "checks": checks}, indent=2))
    for c in checks:
        print(f"{c['status'].upper():5} {c['check']:13} {c['detail']}")
    return 1 if any(c["status"] == "fail" for c in checks) else 0


if __name__ == "__main__":
    sys.exit(main())
