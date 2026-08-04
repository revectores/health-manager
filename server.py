#!/usr/bin/env python3
"""Health manager - Health data visualization server (port 8021)"""

import gc
import json
import logging
import os
import sqlite3
import sys
import threading
import time
import glob
import re
from datetime import datetime, date
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from pathlib import Path

# Unbuffered logging so crashes always appear in the log file
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)
sys.stdout.reconfigure(line_buffering=True)

HOST = "127.0.0.1"
DEFAULT_PORT = int(os.environ.get("PORT", "8021"))

BASE_DIR = Path(__file__).parent

# Default iCloud HealthExport path
HEALTH_EXPORT_PATH = os.environ.get(
    "HEALTH_EXPORT_PATH",
    os.path.expanduser(
        "~/Library/Mobile Documents/iCloud~com~ifunography~HealthExport/Documents/metrics"
    ),
)

DB_PATH = os.environ.get(
    "HEALTH_DB_PATH",
    os.path.expanduser(
        "~/Library/Mobile Documents/com~apple~CloudDocs/database/health-manager/health.db"
    ),
)

# Sleep stage mapping (Japanese → English key)
SLEEP_STAGE_MAP = {
    "コア": "core",
    "深い": "deep",
    "REM": "rem",
    "浅い": "light",
    "起きている": "awake",
    "就床中": "in_bed",
    "InBed": "in_bed",
    "Asleep": "asleep",
}

# Metrics to display prominently
KEY_METRICS = [
    "step_count",
    "resting_heart_rate",
    "heart_rate_variability",
    "weight_body_mass",
    "sleep_analysis",
    "walking_running_distance",
    "active_energy",
    "vo2_max",
    "blood_oxygen_saturation",
    "apple_exercise_time",
    "respiratory_rate",
    "basal_energy_burned",
    "cardio_recovery",
    "body_mass_index",
    "walking_speed",
    "time_in_daylight",
]

# Track indexing state
indexing_state = {
    "total": 0,
    "done": 0,
    "running": False,
    "error": None,
}


def init_db(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS files_indexed (
            filename TEXT PRIMARY KEY,
            file_date TEXT NOT NULL,
            file_mtime REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS daily_metrics (
            date TEXT NOT NULL,
            metric_name TEXT NOT NULL,
            units TEXT,
            sum_value REAL,
            avg_value REAL,
            min_value REAL,
            max_value REAL,
            count INTEGER,
            PRIMARY KEY (date, metric_name)
        );

        CREATE TABLE IF NOT EXISTS sleep_daily (
            date TEXT NOT NULL,
            stage TEXT NOT NULL,
            total_hours REAL NOT NULL,
            PRIMARY KEY (date, stage)
        );

        CREATE INDEX IF NOT EXISTS idx_daily_metrics_name
            ON daily_metrics (metric_name, date);
    """)
    conn.commit()


def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def parse_qty(data_point):
    """Extract numeric value from a data point (handles Avg/qty fields)."""
    if "Avg" in data_point:
        return data_point["Avg"]
    return data_point.get("qty")


def index_file(conn, filepath):
    """Parse one daily JSON file and upsert aggregated data into SQLite."""
    filename = os.path.basename(filepath)
    mtime = os.path.getmtime(filepath)

    # Check if already indexed and unchanged
    row = conn.execute(
        "SELECT file_mtime FROM files_indexed WHERE filename=?", (filename,)
    ).fetchone()
    if row and abs(row["file_mtime"] - mtime) < 1:
        return False  # skip

    # Extract date from filename: HealthAutoExport-YYYY-MM-DD.json
    m = re.search(r"(\d{4}-\d{2}-\d{2})", filename)
    if not m:
        return False
    file_date = m.group(1)

    with open(filepath, "r", encoding="utf-8") as f:
        try:
            doc = json.load(f)
        except json.JSONDecodeError:
            return False

    metrics = doc.get("data", {}).get("metrics", [])

    for metric in metrics:
        name = metric.get("name", "")
        units = metric.get("units", "")
        data = metric.get("data", [])
        if not data:
            continue

        if name == "sleep_analysis":
            # Aggregate by stage
            stage_hours = {}
            for dp in data:
                stage_key = SLEEP_STAGE_MAP.get(dp.get("value", ""), dp.get("value", "unknown"))
                qty = dp.get("qty", 0) or 0
                stage_hours[stage_key] = stage_hours.get(stage_key, 0) + qty

            conn.execute("DELETE FROM sleep_daily WHERE date=?", (file_date,))
            for stage, hours in stage_hours.items():
                conn.execute(
                    "INSERT OR REPLACE INTO sleep_daily (date, stage, total_hours) VALUES (?,?,?)",
                    (file_date, stage, hours),
                )

            # Also store total sleep in daily_metrics
            total = sum(
                v for k, v in stage_hours.items() if k not in ("awake", "in_bed")
            )
            conn.execute(
                """INSERT OR REPLACE INTO daily_metrics
                   (date, metric_name, units, sum_value, avg_value, min_value, max_value, count)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (file_date, name, "hr", total, total, total, total, 1),
            )
        else:
            # Numeric aggregation
            values = [parse_qty(dp) for dp in data if parse_qty(dp) is not None]
            if not values:
                continue

            # For sum-type metrics, sum; for others, avg
            sum_metrics = {
                "step_count", "active_energy", "basal_energy_burned",
                "walking_running_distance", "apple_exercise_time",
                "apple_stand_time", "apple_stand_hour", "flights_climbed",
                "apple_move_time", "time_in_daylight", "handwashing",
                "cycling_distance", "swimming_distance",
            }
            if name in sum_metrics:
                agg_val = sum(values)
            else:
                agg_val = sum(values) / len(values)

            conn.execute(
                """INSERT OR REPLACE INTO daily_metrics
                   (date, metric_name, units, sum_value, avg_value, min_value, max_value, count)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (
                    file_date, name, units,
                    sum(values),
                    sum(values) / len(values),
                    min(values),
                    max(values),
                    len(values),
                ),
            )

    conn.execute(
        "INSERT OR REPLACE INTO files_indexed (filename, file_date, file_mtime) VALUES (?,?,?)",
        (filename, file_date, mtime),
    )
    conn.commit()
    return True


def run_indexer():
    """Background thread: scan and index all JSON files."""
    indexing_state["running"] = True
    try:
        pattern = os.path.join(HEALTH_EXPORT_PATH, "HealthAutoExport-*.json")
        files = sorted(glob.glob(pattern), reverse=True)  # newest first
        indexing_state["total"] = len(files)
        indexing_state["done"] = 0
        log.info(f"Indexer starting: {len(files)} files")

        conn = get_conn()
        init_db(conn)

        for filepath in files:
            try:
                index_file(conn, filepath)
            except MemoryError:
                log.warning(f"MemoryError on {os.path.basename(filepath)}, skipping")
            except Exception as e:
                log.warning(f"Error indexing {os.path.basename(filepath)}: {e}")
            finally:
                gc.collect()  # free memory after each large JSON file
            indexing_state["done"] += 1

        conn.close()
        log.info("Indexer complete")
    except Exception as e:
        log.error(f"Indexer crashed: {e}", exc_info=True)
        indexing_state["error"] = str(e)
    finally:
        indexing_state["running"] = False


class HealthHandler(SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", len(body))
        self.end_headers()
        self.wfile.write(body)

    def send_file(self, path, content_type="text/html; charset=utf-8"):
        with open(path, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", len(body))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)

        if path == "/" or path == "/index.html":
            self.send_file(BASE_DIR / "index.html")
            return

        if path == "/api/status":
            self.send_json(indexing_state)
            return

        if path == "/api/metrics":
            self.handle_metrics_list()
            return

        if path == "/api/metric":
            name = qs.get("name", [""])[0]
            start = qs.get("start", [""])[0]
            end = qs.get("end", [""])[0]
            field = qs.get("field", ["auto"])[0]
            self.handle_metric(name, start, end, field)
            return

        if path == "/api/sleep":
            start = qs.get("start", [""])[0]
            end = qs.get("end", [""])[0]
            self.handle_sleep(start, end)
            return

        if path == "/api/latest":
            self.handle_latest()
            return

        self.send_response(404)
        self.end_headers()

    def handle_metrics_list(self):
        conn = get_conn()
        rows = conn.execute(
            """SELECT metric_name, units, COUNT(*) as days,
                      MIN(date) as first_date, MAX(date) as last_date
               FROM daily_metrics
               GROUP BY metric_name
               ORDER BY metric_name"""
        ).fetchall()
        conn.close()
        result = [dict(r) for r in rows]
        self.send_json(result)

    def handle_metric(self, name, start, end, field):
        if not name:
            self.send_json({"error": "name required"}, 400)
            return

        conn = get_conn()
        params = [name]
        sql = """SELECT date, sum_value, avg_value, min_value, max_value, count, units
                 FROM daily_metrics WHERE metric_name=?"""
        if start:
            sql += " AND date >= ?"
            params.append(start)
        if end:
            sql += " AND date <= ?"
            params.append(end)
        sql += " ORDER BY date"

        rows = conn.execute(sql, params).fetchall()
        conn.close()

        # Choose display field
        sum_metrics = {
            "step_count", "active_energy", "basal_energy_burned",
            "walking_running_distance", "apple_exercise_time",
            "apple_stand_time", "apple_stand_hour", "flights_climbed",
            "apple_move_time", "time_in_daylight", "handwashing",
            "cycling_distance", "swimming_distance",
        }
        use_field = "sum_value" if name in sum_metrics else "avg_value"
        if field != "auto":
            use_field = field

        data = []
        for r in rows:
            data.append({
                "date": r["date"],
                "value": r[use_field],
                "min": r["min_value"],
                "max": r["max_value"],
                "count": r["count"],
                "units": r["units"],
            })

        self.send_json({"metric": name, "field": use_field, "data": data})

    def handle_sleep(self, start, end):
        conn = get_conn()
        params = []
        sql = "SELECT date, stage, total_hours FROM sleep_daily WHERE 1=1"
        if start:
            sql += " AND date >= ?"
            params.append(start)
        if end:
            sql += " AND date <= ?"
            params.append(end)
        sql += " ORDER BY date, stage"

        rows = conn.execute(sql, params).fetchall()
        conn.close()

        # Group by date
        by_date = {}
        for r in rows:
            d = r["date"]
            if d not in by_date:
                by_date[d] = {}
            by_date[d][r["stage"]] = r["total_hours"]

        result = [{"date": d, **stages} for d, stages in sorted(by_date.items())]
        self.send_json(result)

    def handle_latest(self):
        conn = get_conn()
        # Get the most recent date we have data for
        row = conn.execute(
            "SELECT MAX(date) as latest FROM daily_metrics"
        ).fetchone()
        latest_date = row["latest"] if row else None

        if not latest_date:
            conn.close()
            self.send_json({"date": None, "metrics": {}})
            return

        rows = conn.execute(
            """SELECT metric_name, units, sum_value, avg_value, min_value, max_value, count
               FROM daily_metrics WHERE date=?""",
            (latest_date,),
        ).fetchall()

        metrics = {}
        for r in rows:
            metrics[r["metric_name"]] = {
                "units": r["units"],
                "sum": r["sum_value"],
                "avg": r["avg_value"],
                "min": r["min_value"],
                "max": r["max_value"],
                "count": r["count"],
            }

        # Get sleep breakdown for that date
        sleep_rows = conn.execute(
            "SELECT stage, total_hours FROM sleep_daily WHERE date=?",
            (latest_date,),
        ).fetchall()
        sleep_stages = {r["stage"]: r["total_hours"] for r in sleep_rows}

        conn.close()
        self.send_json({
            "date": latest_date,
            "metrics": metrics,
            "sleep_stages": sleep_stages,
        })


def main():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

    # Init DB
    conn = get_conn()
    init_db(conn)
    conn.close()

    # Start background indexer
    t = threading.Thread(target=run_indexer, daemon=True)
    t.start()

    port = DEFAULT_PORT
    server = ThreadingHTTPServer((HOST, port), HealthHandler)
    log.info(f"健康管理器运行于 http://{HOST}:{port}")
    try:
        server.serve_forever()
    except Exception as e:
        log.error(f"Server crashed: {e}", exc_info=True)
        raise


if __name__ == "__main__":
    main()
