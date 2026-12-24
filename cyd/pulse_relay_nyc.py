#!/usr/bin/env python3
"""
pulse_relay_nyc.py - Tableau Pulse -> Cheap Yellow Display relay (NYC 311 metrics)

Signs in to Tableau Cloud with a Personal Access Token, asks Pulse for the
current-value (BAN) insight of each configured metric, and serves a small JSON
document the ESP32 can parse:

    GET http://<this-pc>:8765/metrics

Usage
    python pulse_relay_nyc.py --mock        # fake data, no Tableau needed
    python pulse_relay_nyc.py --list        # list Pulse definitions + metric IDs
    python pulse_relay_nyc.py --dump        # run, and save raw Pulse JSON to ./dumps
    python pulse_relay_nyc.py               # normal run

Config (environment variables or a .env file next to this script)
    TABLEAU_SERVER      https://10ax.online.tableau.com   (your pod URL)
    TABLEAU_SITE        your site contentUrl (the bit after /site/ in the URL)
    TABLEAU_PAT_NAME    PAT name
    TABLEAU_PAT_SECRET  PAT secret
    PULSE_METRIC_IDS    comma-separated metric IDs
    POLL_SECONDS        default 300
    RELAY_PORT          default 8765
    TIME_ZONE           default America/New_York
    PULSE_GRANULARITY   optional override, e.g. GRANULARITY_BY_WEEK or GRANULARITY_BY_DAY
    PULSE_RANGE         optional override, e.g. RANGE_LAST_COMPLETE or RANGE_CURRENT_PARTIAL
                        (leave both blank to use each metric's own time settings)
    HISTORY_MIN_HOURS   add a sparkline point at least this often even if the value
                        is unchanged; default 6 (use 24 for data that refreshes daily)
    SEED_DUCKDB         optional path to elt-lab's warehouse.duckdb (e.g. ../warehouse.duckdb).
                        When set, sparklines show the last SEED_WEEKS complete weeks
                        computed from DuckDB for metrics named in SEED_SQL below.
                        The big number and change still come from Pulse.
    SEED_WEEKS          default 12
"""
import argparse
import json
import math
import os
import random
import re
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
HISTORY_FILE = HERE / "pulse_history.json"
DUMP_DIR = HERE / "dumps"
API_VERSION = "3.22"          # Pulse needs 3.21+
HISTORY_LEN = 30


# ----------------------------------------------------------------- config ---
def load_env():
    env_file = HERE / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def cfg(name, default=None, required=False):
    val = os.getenv(name, default)
    if required and not val:
        raise SystemExit(f"Missing config: {name} (set it in .env or the environment)")
    return val


# -------------------------------------------------------------- utilities ---
def dig(obj, *path, default=None):
    """Safe nested lookup: dig(d, 'a', 'b', 0, 'c')."""
    for key in path:
        try:
            obj = obj[key]
        except (KeyError, IndexError, TypeError):
            return default
    return obj


def to_float(text):
    """'$1.2M' -> 1200000.0, '33.3%' -> 33.3, None if unparseable."""
    if text is None:
        return None
    if isinstance(text, (int, float)):
        return float(text)
    m = re.search(r"([-+\u2212]?[\d,]*\.?\d+)\s*([KMB])?", str(text))
    if not m:
        return None
    num = float(m.group(1).replace(",", "").replace("\u2212", "-"))
    return num * {"K": 1e3, "M": 1e6, "B": 1e9}.get(m.group(2) or "", 1)


def strip_tags(text):
    return re.sub(r"<[^>]+>", "", text or "").strip()


# ---------------------------------------------------------------- history ---
class History:
    """Keeps a short per-metric value history so the CYD can draw a sparkline.
    A point is added when the value changes, or at least every HISTORY_MIN_HOURS."""

    def __init__(self, path, min_hours=6.0):
        self.path = path
        self.min_seconds = min_hours * 3600
        try:
            self.data = json.loads(path.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            self.data = {}

    def add(self, metric_id, value):
        if value is None:
            return self.values(metric_id)
        pts = self.data.setdefault(metric_id, [])
        now = time.time()
        if not pts or pts[-1][1] != value or now - pts[-1][0] > self.min_seconds:
            pts.append([now, value])
            del pts[:-HISTORY_LEN]
            self.path.write_text(json.dumps(self.data))
        return self.values(metric_id)

    def values(self, metric_id):
        return [p[1] for p in self.data.get(metric_id, [])]


# ------------------------------------------------------------- DuckDB seed ---
# Weekly sparkline series for the NYC 311 metrics, computed from elt-lab's mart.
# Keyed by the Pulse definition name (lower case). Each expression must match
# that definition's measure and definition filter.
SEED_SQL = {
    "311 requests":         "count(*)",
    "closed requests":      "count(*) FILTER (WHERE is_closed)",
    "avg resolution hours": "round(avg(resolution_hours), 2)",
    "heat/hot water":       "count(*) FILTER (WHERE complaint_type = 'HEAT/HOT WATER')",
    "noise complaints":     "count(*) FILTER (WHERE complaint_type ILIKE '%noise%')",
    "water leak":          "count(*) FILTER (WHERE complaint_type = 'WATER LEAK')",
}

# Pulse weeks run Sunday-Saturday. date_trunc('week') gives Monday, so shift a day.
SUNDAY = "CAST(date_trunc('week', {d} + INTERVAL 1 DAY) - INTERVAL 1 DAY AS DATE)"


class Seeder:
    """Reads weekly values from DuckDB, read-only. If the pipeline is writing at
    that moment (file locked), it keeps the last good series."""

    def __init__(self, db_path, weeks):
        self.db_path = str((HERE / db_path).resolve()) if not Path(db_path).is_absolute() else db_path
        self.weeks = weeks
        self.cache = {}

    def series(self, names):
        wanted = {n: SEED_SQL[n.lower()] for n in names if n.lower() in SEED_SQL}
        if not wanted:
            return {}
        try:
            import duckdb
            con = duckdb.connect(self.db_path, read_only=True)
            try:
                for name, expr in wanted.items():
                    rows = con.execute(f"""
                        SELECT {SUNDAY.format(d='created_date')} AS wk, {expr} AS v
                        FROM main_marts.fct_requests
                        WHERE {SUNDAY.format(d='created_date')} < {SUNDAY.format(d='current_date')}
                        GROUP BY wk ORDER BY wk DESC LIMIT {int(self.weeks)}""").fetchall()
                    self.cache[name] = [float(v) for _, v in reversed(rows) if v is not None]
            finally:
                con.close()
        except Exception as exc:  # locked, missing file, etc.: keep last good series
            print(f"  seed skipped: {str(exc)[:100]}")
        return {n: self.cache[n] for n in wanted if n in self.cache}


# ----------------------------------------------------------------- Tableau ---
class Pulse:
    def __init__(self, server, site, pat_name, pat_secret, time_zone):
        import requests  # imported here so --mock works without it
        self.requests = requests
        self.server = server.rstrip("/")
        self.site = site
        self.pat_name = pat_name
        self.pat_secret = pat_secret
        self.time_zone = time_zone
        self.token = None
        self.meta_cache = {}   # metric_id -> (metric, definition)

    def sign_in(self):
        url = f"{self.server}/api/{API_VERSION}/auth/signin"
        body = {"credentials": {
            "personalAccessTokenName": self.pat_name,
            "personalAccessTokenSecret": self.pat_secret,
            "site": {"contentUrl": self.site}}}
        r = self.requests.post(url, json=body, headers={"Accept": "application/json"}, timeout=30)
        r.raise_for_status()
        self.token = r.json()["credentials"]["token"]

    def _call(self, method, path, body=None):
        if not self.token:
            self.sign_in()
        for attempt in (1, 2):
            r = self.requests.request(
                method, f"{self.server}{path}", json=body, timeout=60,
                headers={"X-Tableau-Auth": self.token,
                         "Accept": "application/json",
                         "Content-Type": "application/json"})
            if r.status_code == 401 and attempt == 1:
                self.sign_in()          # token expired or PAT used elsewhere
                continue
            r.raise_for_status()
            return r.json()

    # --- discovery
    def list_definitions(self):
        return self._call("GET", "/api/-/pulse/definitions").get("definitions", [])

    def list_metrics(self, definition_id):
        return self._call("GET", f"/api/-/pulse/definitions/{definition_id}/metrics").get("metrics", [])

    # --- metric + definition, cached (they rarely change)
    def metric_and_definition(self, metric_id):
        if metric_id not in self.meta_cache:
            m = self._call("GET", f"/api/-/pulse/metrics/{metric_id}")
            metric = m.get("metric", m)
            d = self._call("GET", f"/api/-/pulse/definitions/{metric['definition_id']}")
            definition = d.get("definition", d)
            self.meta_cache[metric_id] = (metric, definition)
        return self.meta_cache[metric_id]

    def metric_spec(self, metric):
        """The metric's own specification, with the optional time-period override.
        NYC 311 data lands a day or two late, so a 'last complete week' period
        reads more reliably than 'today' or 'yesterday'."""
        spec = json.loads(json.dumps(metric.get("specification", {}) or {}))  # deep copy
        gran, rng = cfg("PULSE_GRANULARITY"), cfg("PULSE_RANGE")
        if gran or rng:
            period = spec.setdefault("measurement_period", {})
            if gran:
                period["granularity"] = gran
            if rng:
                period["range"] = rng
        return spec

    def ban(self, metric_id):
        metric, definition = self.metric_and_definition(metric_id)
        spec = definition.get("specification", {})
        body = {"bundle_request": {
            "version": 1,
            "options": {"output_format": "OUTPUT_FORMAT_TEXT",
                        "time_zone": self.time_zone,
                        "language": "LANGUAGE_EN_US",
                        "locale": "LOCALE_EN_US"},
            "input": {
                "metadata": {"name": dig(definition, "metadata", "name", default="Metric"),
                             "metric_id": metric_id,
                             "definition_id": metric["definition_id"]},
                "metric": {
                    "definition": {"datasource": spec.get("datasource"),
                                   "basic_specification": spec.get("basic_specification"),
                                   "is_running_total": spec.get("is_running_total", False)},
                    "metric_specification": self.metric_spec(metric),
                    "extension_options": metric.get("extension_options")
                                         or definition.get("extension_options", {}),
                    "representation_options": definition.get("representation_options", {}),
                    "insights_options": definition.get("insights_options",
                                                       {"show_insights": True, "settings": []}),
                    "goals": metric.get("goals", {})}}}}
        resp = self._call("POST", "/api/-/pulse/insights/ban", body)
        return resp, metric, definition


def parse_ban(resp, definition):
    """Pull value / change / sentence out of a BAN bundle. Field paths are
    best-effort; run with --dump and check dumps/*.json if something is blank."""
    popc = None
    for group in dig(resp, "bundle_response", "result", "insight_groups", default=[]) or []:
        for ins in group.get("insights", []):
            result = ins.get("result", {})
            if result.get("type") == "popc" or (popc is None and group.get("type") == "ban"):
                popc = result
    popc = popc or {}
    facts = popc.get("facts", {}) or {}
    markup = strip_tags(popc.get("markup") or popc.get("content") or "")

    value = dig(facts, "target_period_value", "formatted")
    raw = dig(facts, "target_period_value", "raw")
    change_abs = dig(facts, "difference", "absolute", "formatted")
    change_pct = dig(facts, "difference", "relative", "formatted")
    rel_raw = dig(facts, "difference", "relative", "raw")
    period = dig(facts, "target_time_period", "label") or ""

    # Fallback: "There was an increase of +2 (+33.3%) over ..."
    if not change_abs and markup:
        m = re.search(r"([-+\u2212][\d,.$€£]+[KMB]?)\s*\(([-+\u2212][\d.,]+%)\)", markup)
        if m:
            change_abs, change_pct = m.group(1), m.group(2)

    delta = rel_raw if isinstance(rel_raw, (int, float)) else to_float(change_pct or change_abs)
    direction = 0 if not delta else (1 if delta > 0 else -1)

    sentiment = dig(definition, "representation_options", "sentiment_type", default="")
    if direction == 0 or "NONE" in sentiment or not sentiment:
        good = None
    else:
        good = (direction > 0) == ("UP_IS_GOOD" in sentiment)

    return {
        "name": dig(definition, "metadata", "name", default="Metric"),
        "value": value or "--",
        "raw": raw if isinstance(raw, (int, float)) else to_float(value),
        "change_abs": change_abs or "",
        "change_pct": change_pct or "",
        "direction": direction,
        "good": good,
        "period": period,
        "markup": markup[:140],
    }


# ------------------------------------------------------------------- mock ---
class Mock:
    # NYC 311 look-alikes, so the CYD layout can be checked before Pulse is set up
    NAMES = [("311 Requests", "", 74_210, False), ("Closed Requests", "", 61_830, True),
             ("Avg Resolution Hours", "", 41.6, False), ("Heat/Hot Water", "", 9_140, False),
             ("Noise Complaints", "", 12_480, False)]

    def __init__(self):
        self.vals = [n[2] for n in self.NAMES]
        self.hist = [[v] for v in self.vals]

    def snapshot(self):
        out = []
        for i, (name, cur, base, up_good) in enumerate(self.NAMES):
            prev = self.vals[i]
            self.vals[i] = max(0, prev * (1 + random.uniform(-0.06, 0.07)))
            self.hist[i] = (self.hist[i] + [self.vals[i]])[-HISTORY_LEN:]
            d = self.vals[i] - prev
            pct = d / prev * 100 if prev else 0
            fmt = (lambda v: f"{cur}{v/1e6:.2f}M") if base > 1e5 else \
                  (lambda v: f"{v:.1f}" if base < 100 else f"{v:,.0f}")
            direction = 0 if abs(d) < 1e-9 else (1 if d > 0 else -1)
            out.append({
                "name": name, "value": fmt(self.vals[i]),
                "change_abs": ("+" if d >= 0 else "-") + fmt(abs(d)),
                "change_pct": f"{pct:+.1f}%", "direction": direction,
                "good": None if direction == 0 else (direction > 0) == up_good,
                "period": "Month to date", "markup": f"Mock data for {name}.",
                "history": [round(v, 3) for v in self.hist[i]],
            })
        return out


# ------------------------------------------------------------------ relay ---
STATE = {"metrics": [], "updated": "", "error": ""}
LOCK = threading.Lock()


def poll_loop(args):
    poll = int(cfg("POLL_SECONDS", "300"))
    if args.mock:
        source = Mock()
    else:
        pulse = Pulse(cfg("TABLEAU_SERVER", required=True), cfg("TABLEAU_SITE", ""),
                      cfg("TABLEAU_PAT_NAME", required=True), cfg("TABLEAU_PAT_SECRET", required=True),
                      cfg("TIME_ZONE", "America/New_York"))
        ids = [i.strip() for i in cfg("PULSE_METRIC_IDS", required=True).split(",") if i.strip()]
        history = History(HISTORY_FILE, float(cfg("HISTORY_MIN_HOURS", "6")))
        seeder = Seeder(cfg("SEED_DUCKDB"), int(cfg("SEED_WEEKS", "12"))) if cfg("SEED_DUCKDB") else None

    while True:
        errors, metrics = [], []
        if args.mock:
            metrics = source.snapshot()
            poll = min(poll, 30)
        else:
            for mid in ids:
                try:
                    resp, metric, definition = pulse.ban(mid)
                    if args.dump:
                        DUMP_DIR.mkdir(exist_ok=True)
                        (DUMP_DIR / f"{mid}.json").write_text(json.dumps(
                            {"metric": metric, "definition": definition, "ban": resp}, indent=2))
                    row = parse_ban(resp, definition)
                    row["history"] = history.add(mid, row.pop("raw"))
                    metrics.append(row)
                except Exception as exc:            # keep serving the others
                    errors.append(f"{mid[:8]}: {exc}"[:80])
        if not args.mock and seeder and metrics:
            seeded = seeder.series([m["name"] for m in metrics])
            for m in metrics:
                if len(seeded.get(m["name"], [])) >= 2:
                    m["history"] = seeded[m["name"]]
        with LOCK:
            if metrics or not STATE["metrics"]:
                STATE["metrics"] = metrics
            STATE["updated"] = datetime.now().strftime("%b %d %I:%M %p")
            STATE["error"] = "; ".join(errors)[:120]
        print(f"[{STATE['updated']}] {len(metrics)} metric(s)" + (f"  errors: {STATE['error']}" if errors else ""))
        time.sleep(poll)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.split("?")[0] not in ("/", "/metrics"):
            self.send_error(404)
            return
        with LOCK:
            body = json.dumps(STATE, separators=(",", ":")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def list_ids():
    pulse = Pulse(cfg("TABLEAU_SERVER", required=True), cfg("TABLEAU_SITE", ""),
                  cfg("TABLEAU_PAT_NAME", required=True), cfg("TABLEAU_PAT_SECRET", required=True),
                  cfg("TIME_ZONE", "America/New_York"))
    for d in pulse.list_definitions():
        did = dig(d, "metadata", "id")
        print(f"\nDefinition: {dig(d, 'metadata', 'name')}  ({did})")
        for m in pulse.list_metrics(did):
            filters = dig(m, "specification", "filters", default=[]) or []
            ftxt = ", ".join(f"{f.get('field')}={f.get('categorical_values', '')}" for f in filters) or "no filters"
            print(f"   metric {m.get('id')}   {'(default) ' if m.get('is_default') else ''}{ftxt}")


def main():
    load_env()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mock", action="store_true", help="serve fake data")
    ap.add_argument("--list", action="store_true", help="list definitions and metric IDs, then exit")
    ap.add_argument("--dump", action="store_true", help="save raw Pulse responses to ./dumps")
    args = ap.parse_args()

    if args.list:
        list_ids()
        print("\n(done - if nothing is listed above, the site has no Pulse metric definitions yet)")
        return

    if not args.mock:
        missing = [k for k in ("TABLEAU_SERVER", "TABLEAU_PAT_NAME", "TABLEAU_PAT_SECRET", "PULSE_METRIC_IDS")
                   if not os.getenv(k)]
        if missing:
            raise SystemExit(f"ERROR: missing in .env: {', '.join(missing)}\n"
                             f"(.env looked for at {HERE / '.env'})\n"
                             "Run  python pulse_relay_nyc.py --list  to find metric IDs.")
        print(f"Fetching {len(os.getenv('PULSE_METRIC_IDS').split(','))} metric(s) from "
              f"{os.getenv('TABLEAU_SERVER')} site '{os.getenv('TABLEAU_SITE', '')}'...")

    def safe_loop():
        try:
            poll_loop(args)
        except BaseException:
            import traceback
            traceback.print_exc()
            print("Polling stopped because of the error above.")

    threading.Thread(target=safe_loop, daemon=True).start()
    port = int(cfg("RELAY_PORT", "8765"))
    print(f"Relay listening on http://0.0.0.0:{port}/metrics {'(MOCK)' if args.mock else ''}")
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
