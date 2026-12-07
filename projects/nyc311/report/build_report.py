"""
Builds the public NYC 311 report page (static HTML) from the Databricks KPI tables.

The SQL is read from the dashboard definition (../dashboard/nyc_311_kpi.lvdash.json),
so the public page and the Databricks dashboard always show the same numbers.

Environment variables (GitHub Actions secrets; never put the values in code):
    DATABRICKS_HOST          e.g. https://xxxx.cloud.databricks.com
    DATABRICKS_TOKEN         token with read access to the pd_reporting tables
    DATABRICKS_WAREHOUSE_ID  SQL warehouse that runs the queries

Usage:
    python build_report.py --out site
Writes site/nyc311/index.html and a small site/index.html landing page.
Only the Python standard library is used.
"""

import argparse
import html
import json
import os
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
DASHBOARD_FILE = HERE.parent / "dashboard" / "nyc_311_kpi.lvdash.json"
DATASETS = ["summary", "daily", "groups", "resolution", "backlog", "heatmap", "hotspots"]


# ---------- Databricks SQL Statement Execution API ----------

def api(method, path, body=None):
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    req = urllib.request.Request(
        host + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}",
                 "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        return json.loads(resp.read())


def run_sql(statement):
    """Run one statement on the warehouse and return a list of dicts."""
    resp = api("POST", "/api/2.0/sql/statements", {
        "statement": statement,
        "warehouse_id": os.environ["DATABRICKS_WAREHOUSE_ID"],
        "wait_timeout": "50s",          # wait up to 50 s inline; poll after that
        "on_wait_timeout": "CONTINUE",
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
    })
    while resp["status"]["state"] in ("PENDING", "RUNNING"):   # serverless may need a cold start
        time.sleep(5)
        resp = api("GET", f"/api/2.0/sql/statements/{resp['statement_id']}")
    if resp["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"Query failed: {resp['status'].get('error', resp['status'])}")
    cols = [c["name"] for c in resp["manifest"]["schema"]["columns"]]
    rows = resp.get("result", {}).get("data_array") or []
    return [dict(zip(cols, r)) for r in rows]


def load_queries():
    """SQL for each dataset, taken from the dashboard definition."""
    dash = json.loads(DASHBOARD_FILE.read_text())
    queries = {d["name"]: "".join(d["queryLines"]) for d in dash["datasets"]}
    missing = [n for n in DATASETS if n not in queries]
    if missing:
        raise RuntimeError(f"Datasets missing from {DASHBOARD_FILE.name}: {missing}")
    return {n: queries[n] for n in DATASETS}


# ---------- HTML ----------

def num(v):
    return None if v is None else float(v)


def fmt(v, decimals=0):
    if v is None:
        return "–"
    v = float(v)
    if decimals == 0 and abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:,.{decimals}f}"


def heatmap_table(rows):
    """Weekday x hour heatmap as a coloured HTML table (no chart library needed)."""
    grid, peak = {}, 1.0
    for r in rows:
        grid[(r["weekday"], int(r["created_hour"]))] = num(r["requests"])
        peak = max(peak, num(r["requests"]))
    days = sorted({r["weekday"] for r in rows})          # '1 Sun' .. '7 Sat' sort naturally
    head = "".join(f"<th>{h}</th>" for h in range(24))
    body = []
    for d in days:
        cells = []
        for h in range(24):
            v = grid.get((d, h), 0)
            a = 0.08 + 0.92 * (v / peak)
            cells.append(f'<td style="background:rgba(56,139,253,{a:.2f})" title="{html.escape(d)} {h}:00 · {v:,.0f}"></td>')
        body.append(f"<tr><th>{html.escape(d[2:])}</th>{''.join(cells)}</tr>")
    return f'<table class="heat"><tr><th></th>{head}</tr>{"".join(body)}</table>'


def render(data, built_at):
    s = data["summary"][0] if data["summary"] else {}
    counters = [
        ("Total requests", fmt(s.get("total_requests")), "Created in the last 28 complete days"),
        ("SLA compliance", f"{fmt(s.get('sla_compliance_pct'), 1)}%", "Closed on time / closed with a due date"),
        ("Open and overdue", fmt(s.get("open_overdue")), "Open requests past their due date"),
        ("Median resolution", f"{fmt(s.get('median_resolution_hours'), 1)} h", "Half of closed requests were faster"),
    ]
    cards = "".join(f'<div class="card"><div class="label">{t}</div><div class="value">{v}</div>'
                    f'<div class="hint">{h}</div></div>' for t, v, h in counters)

    groups = sorted(data["groups"], key=lambda r: -num(r["requests"]))
    res = sorted(data["resolution"], key=lambda r: -num(r["median_hours"]))
    order = ["0-7 days", "7-30 days", "30-90 days", "90+ days"]
    backlog = sorted(data["backlog"], key=lambda r: order.index(r["age_bucket"]) if r["age_bucket"] in order else 99)

    chart_data = {
        "daily": {"labels": [r["created_dt"] for r in data["daily"]],
                  "requests": [num(r["requests"]) for r in data["daily"]],
                  "avg7": [num(r["avg_7d"]) for r in data["daily"]]},
        "groups": {"labels": [r["complaint_group"] for r in groups],
                   "values": [num(r["requests"]) for r in groups]},
        "resolution": {"labels": [r["agency"] for r in res],
                       "p50": [num(r["median_hours"]) for r in res],
                       "p90": [num(r["p90_hours"]) for r in res]},
        "backlog": {"labels": [r["age_bucket"] for r in backlog],
                    "overdue": [num(r["overdue"]) for r in backlog],
                    "within": [num(r["within_sla"]) for r in backlog]},
        "hotspots": [[num(r["latitude"]), num(r["longitude"]), num(r["requests"])] for r in data["hotspots"]],
    }

    return TEMPLATE.replace("{{CARDS}}", cards) \
                   .replace("{{HEATMAP}}", heatmap_table(data["heatmap"])) \
                   .replace("{{BUILT_AT}}", built_at) \
                   .replace("{{DATA}}", json.dumps(chart_data))


TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NYC 311 Service Requests – weekly report</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.css">
<script src="https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.js"></script>
<style>
  body { margin: 0; background: #0d1117; color: #e6edf3; font: 15px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }
  main { max-width: 1200px; margin: 0 auto; padding: 32px 20px 48px; }
  h1 { margin: 0 0 4px; font-size: 28px; }
  .sub { color: #8b949e; margin: 0 0 24px; }
  .sub a { color: #58a6ff; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; margin-bottom: 16px; }
  .card, .panel { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 16px 18px; }
  .label { font-weight: 600; }
  .value { font-size: 34px; font-weight: 700; margin: 6px 0; }
  .hint, .desc { color: #8b949e; font-size: 13px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(460px, 1fr)); gap: 16px; margin-top: 16px; }
  .panel h2 { font-size: 16px; margin: 0; }
  .desc { margin: 2px 0 12px; }
  .box { position: relative; height: 320px; }
  .wide .box { height: 300px; }
  #map { height: 360px; border-radius: 8px; }
  table.heat { border-collapse: separate; border-spacing: 2px; width: 100%; font-size: 11px; color: #8b949e; }
  table.heat td { height: 26px; border-radius: 3px; }
  table.heat th { font-weight: 400; }
  footer { color: #8b949e; font-size: 13px; margin-top: 28px; }
  footer a { color: #58a6ff; }
</style>
</head>
<body>
<main>
  <h1>NYC 311 Service Requests</h1>
  <p class="sub">Rolling last 28 complete days · built automatically every Monday from Databricks ·
     <a href="https://github.com/studioblupix-alt/job-market-intelligence-platform/tree/main/projects/nyc311">how it is built</a></p>

  <div class="cards">{{CARDS}}</div>

  <div class="panel wide"><h2>How is request volume changing?</h2>
    <p class="desc">Daily requests and the 7-day moving average</p><div class="box"><canvas id="daily"></canvas></div></div>

  <div class="grid">
    <div class="panel"><h2>What are residents complaining about?</h2>
      <p class="desc">Requests by complaint group</p><div class="box"><canvas id="groups"></canvas></div></div>
    <div class="panel"><h2>Which agencies resolve fastest?</h2>
      <p class="desc">Median (P50) and P90 resolution hours, agencies with 50+ closed requests</p><div class="box"><canvas id="resolution"></canvas></div></div>
    <div class="panel"><h2>How big and old is the backlog?</h2>
      <p class="desc">Open requests by age</p><div class="box"><canvas id="backlog"></canvas></div></div>
    <div class="panel"><h2>When do complaints happen?</h2>
      <p class="desc">Requests by weekday and hour (darker = more)</p>{{HEATMAP}}</div>
  </div>

  <div class="panel" style="margin-top:16px"><h2>Where are the hotspots?</h2>
    <p class="desc">Cells of about 100 m with 20+ requests (circle size = requests)</p><div id="map"></div></div>

  <footer>Data: NYC Open Data, 311 Service Requests. Last built {{BUILT_AT}} UTC.
    Pipeline: NYC Open Data API → AWS Lambda → S3 → Databricks (RD → PD) → this page (GitHub Actions + Pages).</footer>
</main>
<script>
const D = {{DATA}};
Chart.defaults.color = "#8b949e";
Chart.defaults.borderColor = "#30363d";
const BLUE = "#388bfd", AMBER = "#f0b429", RED = "#f85149";
const hbar = { indexAxis: "y", maintainAspectRatio: false, plugins: { legend: { position: "bottom" } } };

new Chart(document.getElementById("daily"), { type: "line",
  data: { labels: D.daily.labels, datasets: [
    { label: "Requests", data: D.daily.requests, borderColor: BLUE, tension: 0.25, pointRadius: 0 },
    { label: "7-day average", data: D.daily.avg7, borderColor: AMBER, tension: 0.25, pointRadius: 0 } ] },
  options: { maintainAspectRatio: false, plugins: { legend: { position: "bottom" } } } });

new Chart(document.getElementById("groups"), { type: "bar",
  data: { labels: D.groups.labels, datasets: [{ label: "Requests", data: D.groups.values, backgroundColor: BLUE }] },
  options: { ...hbar, plugins: { legend: { display: false } } } });

new Chart(document.getElementById("resolution"), { type: "bar",
  data: { labels: D.resolution.labels, datasets: [
    { label: "Median hours", data: D.resolution.p50, backgroundColor: BLUE },
    { label: "P90 hours", data: D.resolution.p90, backgroundColor: AMBER } ] },
  options: hbar });

new Chart(document.getElementById("backlog"), { type: "bar",
  data: { labels: D.backlog.labels, datasets: [
    { label: "Overdue", data: D.backlog.overdue, backgroundColor: RED },
    { label: "Not overdue", data: D.backlog.within, backgroundColor: BLUE } ] },
  options: { ...hbar, scales: { x: { stacked: true }, y: { stacked: true } } } });

const map = L.map("map").setView([40.71, -73.95], 10);
// Esri dark gray canvas: free basemap that needs no API key
L.tileLayer("https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",
  { attribution: "Tiles &copy; Esri &mdash; Esri, DeLorme, NAVTEQ", maxZoom: 16 }).addTo(map);
const peak = Math.max(1, ...D.hotspots.map(p => p[2]));
D.hotspots.forEach(([lat, lon, n]) => L.circleMarker([lat, lon],
  { radius: 2 + 10 * Math.sqrt(n / peak), color: BLUE, weight: 0, fillOpacity: 0.55 })
  .bindTooltip(n + " requests").addTo(map));
</script>
</body>
</html>
"""

LANDING = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Data engineering portfolio</title>
<style>body{margin:0;background:#0d1117;color:#e6edf3;font:16px/1.6 system-ui,sans-serif}
main{max-width:760px;margin:0 auto;padding:48px 20px}a{color:#58a6ff}</style></head>
<body><main><h1>Data engineering portfolio</h1>
<ul><li><a href="nyc311/">NYC 311 Service Requests – weekly report</a> (refreshed every Monday)</li></ul>
<p><a href="https://github.com/studioblupix-alt/job-market-intelligence-platform">Source code on GitHub</a></p>
</main></body></html>
"""


def main():
    p = argparse.ArgumentParser(description="Build the NYC 311 report page.")
    p.add_argument("--out", default="site", help="Output folder (default: site)")
    args = p.parse_args()

    missing = [v for v in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_WAREHOUSE_ID")
               if not os.environ.get(v)]
    if missing:
        raise SystemExit(f"Missing environment variables: {missing}")

    data = {}
    for name, sql in load_queries().items():
        data[name] = run_sql(sql)
        print(f"{name}: {len(data[name])} rows")
    if not data["daily"]:
        raise RuntimeError("No daily data returned; refusing to publish an empty report.")

    out = Path(args.out)
    (out / "nyc311").mkdir(parents=True, exist_ok=True)
    built_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    (out / "nyc311" / "index.html").write_text(render(data, built_at), encoding="utf-8")
    (out / "index.html").write_text(LANDING, encoding="utf-8")
    print(f"Report written to {out / 'nyc311' / 'index.html'}")


if __name__ == "__main__":
    main()
