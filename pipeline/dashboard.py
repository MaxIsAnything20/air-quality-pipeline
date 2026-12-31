"""Build a static dashboard (docs/index.html) from the warehouse marts.
GitHub Pages serves the docs/ folder, so every scheduled run republishes it."""

from __future__ import annotations

import html
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "warehouse.duckdb"
OUT = ROOT / "docs" / "index.html"


def build() -> str:
    con = duckdb.connect(str(DB), read_only=True)
    con.sql("set TimeZone = 'UTC'")
    score = con.sql("select * from city_scorecard order by cleanest_rank").df()
    daily = con.sql(
        """select d.city_id, c.city_name, cast(d.observed_date as varchar) as day, d.pm25_avg
           from fct_city_daily d join dim_city c using (city_id)
           where d.completeness = 1
           order by d.observed_date"""
    ).df()
    latest = con.execute("select max(observed_at) from fct_air_quality_hourly").fetchone()[0]
    rows = con.execute("select count(*) from fct_air_quality_hourly").fetchone()[0]
    quality = json.loads((ROOT / "data" / "quality.json").read_text()) if (ROOT / "data" / "quality.json").exists() else {"checks": []}

    days = sorted(daily["day"].unique())
    series = []
    for city, part in daily.groupby("city_name"):
        by_day = dict(zip(part["day"], part["pm25_avg"]))
        series.append({"label": city, "data": [by_day.get(d) for d in days]})

    score_rows = "\n".join(
        f"<tr><td>{r.cleanest_rank}</td><td>{html.escape(r.city_name)}, {html.escape(r.region)}</td>"
        f"<td>{r.pm25_avg_30d:.1f}</td><td>{r.pm25_peak_30d:.1f}</td><td>{int(r.aqi_peak_30d)}</td>"
        f"<td>{int(r.hours_over_100_aqi_30d)}</td></tr>"
        for r in score.itertuples()
    )
    badge = {"pass": "ok", "warn": "warn", "fail": "bad"}
    checks = "\n".join(
        f"<li class='{badge.get(c['status'], 'warn')}'><b>{html.escape(c['check'])}</b> {html.escape(c['detail'])}</li>"
        for c in quality["checks"]
    )
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Air quality pipeline</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
 body {{ font: 15px/1.5 system-ui, sans-serif; max-width: 980px; margin: 32px auto; padding: 0 16px; color: #1f2328; }}
 h1 {{ font-size: 24px; margin-bottom: 4px; }} .sub {{ color: #59636e; margin-top: 0; }}
 table {{ border-collapse: collapse; width: 100%; margin: 12px 0 24px; }}
 th, td {{ text-align: left; padding: 6px 10px; border-bottom: 1px solid #d1d9e0; }} th {{ font-weight: 600; }}
 td:nth-child(n+3), th:nth-child(n+3) {{ text-align: right; font-variant-numeric: tabular-nums; }}
 ul.checks {{ list-style: none; padding: 0; }} ul.checks li {{ padding: 4px 8px; margin: 4px 0; border-left: 4px solid; }}
 li.ok {{ border-color: #1a7f37; }} li.warn {{ border-color: #9a6700; }} li.bad {{ border-color: #cf222e; }}
</style></head><body>
<h1>Air quality pipeline</h1>
<p class="sub">Hourly PM2.5, PM10, ozone, NO<sub>2</sub> and US AQI for {len(score)} cities from the Open-Meteo Air Quality API.
{rows:,} hourly rows, latest reading {latest:%Y-%m-%d %H:%M} UTC. Rebuilt by a scheduled GitHub Actions run.</p>
<h2>Last 30 complete days</h2>
<table><thead><tr><th>#</th><th>City</th><th>Avg PM2.5 (µg/m³)</th><th>Peak PM2.5</th><th>Peak AQI</th><th>Hours with AQI over 100</th></tr></thead>
<tbody>{score_rows}</tbody></table>
<h2>Daily average PM2.5</h2>
<canvas id="pm25" height="110"></canvas>
<h2>Data quality (latest run)</h2>
<ul class="checks">{checks}</ul>
<p class="sub">Source: <a href="https://open-meteo.com/en/docs/air-quality-api">Open-Meteo</a> (CAMS model data, not ground monitors). Code: <a href="https://github.com/MaxIsAnything20/air-quality-pipeline">github.com/MaxIsAnything20/air-quality-pipeline</a>.</p>
<script>
new Chart(document.getElementById('pm25'), {{
  type: 'line',
  data: {{ labels: {json.dumps(days)}, datasets: {json.dumps(series)}.map(s => ({{...s, pointRadius: 0, borderWidth: 1.5, spanGaps: true}})) }},
  options: {{ interaction: {{ mode: 'index', intersect: false }}, scales: {{ y: {{ title: {{ display: true, text: 'µg/m³' }} }} }} }}
}});
</script>
</body></html>
"""


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(build())
    print("wrote", OUT)
