#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Mihomo multi-device traffic statistics collector (Windows / Linux, stdlib only)

Purpose
-------
Periodically polls the external controller API (GET /connections) of every
device running a mihomo core (Clash Verge, Clash Meta for Android, etc.) and
stores traffic in SQLite at two levels:

  1. Device level: downloadTotal / uploadTotal cumulative counters sampled
     every ~60s by default, to answer "how much traffic did device X use on
     day Y".
  2. Connection level: per-connection upload/download deltas accumulated by
     connection id (flushed every ~30s by default), to answer "which
     domain / IP consumed the traffic" (aggregated by device x day x target).

Usage
-----
  python clash_traffic_stats.py                  # run the collector in the foreground
  python clash_traffic_stats.py --report         # print a report for the last 7 days and exit
  python clash_traffic_stats.py --report --days 30 --top 20

On first run a default config.json is auto-created next to the script; edit
the devices list in it. When running as a Windows service, prefer absolute
paths for db / log in config.json.

Data retention
--------------
conn_deltas / device_samples rows older than `retention_days` (default 30) are
pruned automatically — once at startup and then every maintenance_interval_sec
(default 6h). SQLite runs with incremental auto-vacuum so pruned pages are
actually returned to the filesystem; without this the detail table would grow
without bound and --report would scan it all.

Known limitations
-----------------
/connections only returns connections that are currently alive; short
connections that open and close between polls only show up in the device-level
counters and cannot be attributed per destination. Keep the poll interval small
(default 2s); the attribution error grows with the interval.
"""

import argparse
import json
import logging
import logging.handlers
import os
import sqlite3
import sys
import time
import urllib.request
from collections import defaultdict, OrderedDict
from datetime import date, timedelta

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

__version__ = "1.1.0"

DEFAULT_CONFIG = OrderedDict([
    ("poll_interval_sec", 2),              # /connections poll interval (seconds)
    ("sample_interval_sec", 60),           # device counter sampling interval (seconds)
    ("flush_interval_sec", 30),            # connection delta flush interval (seconds)
    ("request_timeout_sec", 5),            # HTTP request timeout (seconds)
    ("retention_days", 30),                # keep detail rows this many days, then prune
    ("maintenance_interval_sec", 21600),   # prune / reclaim space every N seconds (6h)
    ("db", os.path.join(SCRIPT_DIR, "traffic_stats.db")),
    ("log", os.path.join(SCRIPT_DIR, "traffic_stats.log")),
    ("devices", [
        {
            "name": "windows-pc",
            "base_url": "http://127.0.0.1:9090",
            "secret": "",
            "enabled": True,
        },
        {
            "name": "android-phone",
            # Same setup for every device: point base_url at the device's
            # tailnet (or LAN) IP and fill in the external-controller secret.
            "base_url": "http://192.0.2.1:9090",
            "secret": "",
            "enabled": True,
        },
    ]),
])


def _resolve(path, base):
    if os.path.isabs(path):
        return path
    return os.path.normpath(os.path.join(base, path))


def fmt_bytes(n):
    n = max(0, int(n or 0))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return "%d B" % n if unit == "B" else "%.2f %s" % (n, unit)
        n /= 1024.0


def load_config(path, log):
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(DEFAULT_CONFIG, f, ensure_ascii=False, indent=2)
    log.info("auto-created default config: %s (edit devices and restart)", path)
    return json.loads(json.dumps(DEFAULT_CONFIG))


def fetch_connections(dev, timeout):
    url = dev["base_url"].rstrip("/") + "/connections"
    req = urllib.request.Request(url, headers={"User-Agent": "clash-traffic-stats"})
    secret = dev.get("secret")
    if secret:
        req.add_header("Authorization", "Bearer " + secret)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.load(resp)


class Collector(object):
    def __init__(self, config, db_path, log):
        self.log = log
        self.poll_interval = max(1, int(config.get("poll_interval_sec", 2)))
        self.sample_interval = max(5, int(config.get("sample_interval_sec", 60)))
        self.flush_interval = max(5, int(config.get("flush_interval_sec", 30)))
        self.timeout = float(config.get("request_timeout_sec", 5))
        self.retention_days = max(1, int(config.get("retention_days", 30)))
        self.maintenance_interval = max(300, int(config.get("maintenance_interval_sec", 21600)))
        self.last_maintenance = 0.0
        self.devices = [d for d in config.get("devices", []) if d.get("enabled", True)]
        if not self.devices:
            raise SystemExit("devices list is empty or all disabled, check config")
        self.db = sqlite3.connect(db_path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self._tune_db()
        self._init_schema()
        self.conn_states = {d["name"]: {} for d in self.devices}
        self.last_sample_ts = {}
        self.last_err_ts = {}

    # ---------- internals ----------

    def _tune_db(self):
        # Enable incremental auto-vacuum once (VACUUM rewrites the file, so only
        # do it when the flag needs to be flipped). With it, rows pruned by
        # _maintain() actually shrink the file instead of leaving dead pages.
        try:
            mode = self.db.execute("PRAGMA auto_vacuum").fetchone()[0]
            if mode == 0:
                self.db.execute("PRAGMA auto_vacuum=INCREMENTAL")
                self.db.execute("VACUUM")
        except sqlite3.Error as e:
            self.log.warning("auto-vacuum setup failed: %s", e)

    def _init_schema(self):
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS device_samples(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          device TEXT NOT NULL,
          ts INTEGER NOT NULL,
          up_total INTEGER NOT NULL,
          down_total INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS conn_deltas(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          device TEXT NOT NULL,
          ts INTEGER NOT NULL,
          conn_id TEXT,
          host TEXT,
          dst_ip TEXT,
          dst_port TEXT,
          src_ip TEXT,
          conn_type TEXT,
          network TEXT,
          rule TEXT,
          rule_payload TEXT,
          up INTEGER NOT NULL,
          down INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_samples_device_ts ON device_samples(device, ts);
        CREATE INDEX IF NOT EXISTS idx_deltas_device_ts ON conn_deltas(device, ts);
        -- plain ts index so the report's ts-range scan stays narrow
        CREATE INDEX IF NOT EXISTS idx_deltas_ts ON conn_deltas(ts);
        """)
        self.db.commit()

    def _throttled(self, key, level, fmt, *args):
        now = time.time()
        if now - self.last_err_ts.get(key, 0) < 60:
            return
        self.last_err_ts[key] = now
        getattr(self.log, level)(fmt, *args)

    # ---------- main loop ----------

    def run(self):
        self.log.info("collector started, devices: %s", ", ".join(d["name"] for d in self.devices))
        try:
            while True:
                t0 = time.monotonic()
                now = time.time()
                if now - self.last_maintenance >= self.maintenance_interval:
                    self._maintain(now)
                    self.last_maintenance = now
                for dev in self.devices:
                    self._poll_once(dev)
                try:
                    self.db.commit()
                except Exception as e:
                    self._throttled("db", "error", "database write failed: %s", e)
                elapsed = time.monotonic() - t0
                time.sleep(max(0.2, self.poll_interval - elapsed))
        except KeyboardInterrupt:
            self.log.info("interrupted, flushing and exiting")
        finally:
            self._flush_all()
            try:
                self.db.commit()
            except Exception:
                pass
            self.db.close()

    def _maintain(self, now):
        cutoff = int(now) - self.retention_days * 86400
        try:
            del_deltas = self.db.execute("DELETE FROM conn_deltas WHERE ts < ?", (cutoff,)).rowcount
            del_samples = self.db.execute("DELETE FROM device_samples WHERE ts < ?", (cutoff,)).rowcount
            if del_deltas or del_samples:
                self.db.execute("PRAGMA incremental_vacuum")
            self.db.commit()
            self.log.info("maintenance: pruned %d conn_deltas, %d device_samples "
                          "(retention %d days)", del_deltas, del_samples, self.retention_days)
        except sqlite3.Error as e:
            self._throttled("maint", "error", "maintenance failed: %s", e)

    def _poll_once(self, dev):
        name = dev["name"]
        try:
            data = fetch_connections(dev, self.timeout)
        except Exception as e:
            self._throttled("poll:%s" % name, "warning", "[%s] poll failed: %s", name, e)
            return
        try:
            self._process(dev, data)
        except Exception as e:
            self._throttled("proc:%s" % name, "error", "[%s] data processing failed: %s", name, e)

    def _process(self, dev, data):
        name = dev["name"]
        now = time.time()
        # 1) device-level cumulative counter sampling
        if now - self.last_sample_ts.get(name, 0) >= self.sample_interval:
            try:
                self.db.execute(
                    "INSERT INTO device_samples(device, ts, up_total, down_total) VALUES (?,?,?,?)",
                    (name, int(now),
                     int(data.get("uploadTotal") or 0),
                     int(data.get("downloadTotal") or 0)),
                )
            except (TypeError, ValueError):
                pass
            self.last_sample_ts[name] = now
        # 2) per-connection delta accumulation
        states = self.conn_states[name]
        seen = set()
        for c in data.get("connections") or []:
            cid = c.get("id")
            if not cid:
                continue
            seen.add(cid)
            st = states.get(cid)
            if st is None:
                md = c.get("metadata") or {}
                try:
                    up = int(c.get("upload") or 0)
                    down = int(c.get("download") or 0)
                except (TypeError, ValueError):
                    continue
                # first sight of this connection: use current counters as the
                # baseline so pre-existing bytes are not attributed
                states[cid] = {
                    "host": md.get("host") or "",
                    "dst_ip": md.get("destinationIP") or "",
                    "dst_port": str(md.get("destinationPort") or ""),
                    "src_ip": md.get("sourceIP") or "",
                    "conn_type": md.get("type") or "",
                    "network": md.get("network") or "",
                    "rule": c.get("rule") or "",
                    "rule_payload": c.get("rulePayload") or "",
                    "up": up, "down": down,
                    "flush_up": up, "flush_down": down,
                    "flush_ts": now,
                }
            else:
                try:
                    st["up"] = int(c.get("upload") or 0)
                    st["down"] = int(c.get("download") or 0)
                except (TypeError, ValueError):
                    continue
                if now - st["flush_ts"] >= self.flush_interval:
                    self._flush_conn(name, cid, st, now, force=False)
        # 3) connections that disappeared: settle the last delta and drop them
        for cid in list(states.keys()):
            if cid not in seen:
                self._flush_conn(name, cid, states[cid], now, force=True)
                del states[cid]

    def _flush_conn(self, name, cid, st, now, force):
        up, down = st["up"], st["down"]
        res_up = up - st["flush_up"]
        res_down = down - st["flush_down"]
        if res_up > 0 or res_down > 0:
            self.db.execute(
                "INSERT INTO conn_deltas(device, ts, conn_id, host, dst_ip, dst_port, src_ip,"
                " conn_type, network, rule, rule_payload, up, down) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (name, int(now), cid, st["host"], st["dst_ip"], st["dst_port"], st["src_ip"],
                 st["conn_type"], st["network"], st["rule"], st["rule_payload"],
                 res_up, res_down),
            )
        st["flush_up"], st["flush_down"], st["flush_ts"] = up, down, now

    def _flush_all(self):
        now = time.time()
        for name, states in self.conn_states.items():
            for cid, st in list(states.items()):
                self._flush_conn(name, cid, st, now, force=True)
                del states[cid]


def summarize(db_path, days, top):
    if not os.path.exists(db_path):
        print("database not found: %s (run the collector first to accumulate data)" % db_path)
        return
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    today = date.today()
    start = today - timedelta(days=days - 1)
    start_ts = int(time.mktime(start.timetuple()))

    # device x day: deltas of the cumulative counters (attributed to the day of
    # the later sample in each pair)
    day_dev = defaultdict(lambda: defaultdict(lambda: [0, 0]))
    by_dev = OrderedDict()
    for r in conn.execute("SELECT device, ts, up_total, down_total FROM device_samples ORDER BY device, ts"):
        by_dev.setdefault(r["device"], []).append(r)
    for dev, samples in by_dev.items():
        for a, b in zip(samples, samples[1:]):
            d_up = max(0, b["up_total"] - a["up_total"])
            d_down = max(0, b["down_total"] - a["down_total"])
            if d_up == 0 and d_down == 0:
                continue
            d = date.fromtimestamp(b["ts"])
            if start <= d <= today:
                day_dev[dev][d.isoformat()][0] += d_up
                day_dev[dev][d.isoformat()][1] += d_down

    # device x day x target: connection delta details
    host_rows = conn.execute(
        """SELECT device,
                  date(ts, 'unixepoch', 'localtime') AS day,
                  COALESCE(NULLIF(TRIM(host), ''), dst_ip) AS target,
                  SUM(up) AS up, SUM(down) AS down
           FROM conn_deltas
           WHERE ts >= ?
           GROUP BY device, day, target
           ORDER BY day, device, (up + down) DESC""",
        (start_ts,),
    ).fetchall()
    conn.close()

    devices = sorted(set(day_dev.keys()) | {r["device"] for r in host_rows})

    print("=" * 80)
    print("Daily traffic summary (last %d days, proxied traffic only)" % days)
    print("=" * 80)
    print("%-11s %-14s %12s %12s %12s" % ("Date", "Device", "Upload", "Download", "Total"))
    print("-" * 80)
    any_data = False
    for i in range(days - 1, -1, -1):
        ds = (today - timedelta(days=i)).isoformat()
        for dev in devices:
            up, down = day_dev[dev].get(ds, (0, 0))
            if up == 0 and down == 0:
                continue
            any_data = True
            print("%-11s %-14s %12s %12s %12s" % (ds, dev, fmt_bytes(up), fmt_bytes(down), fmt_bytes(up + down)))
    if not any_data:
        print("(no data: devices may be offline, or external-controller not enabled/reachable)")

    print()
    print("=" * 80)
    print("Top %d destinations (domain/IP) by upload+download" % top)
    print("=" * 80)
    by_day_dev = OrderedDict()
    for r in host_rows:
        by_day_dev.setdefault((r["day"], r["device"]), []).append(r)
    if not by_day_dev:
        print("(no per-connection detail yet)")
    for (ds, dev), rows in by_day_dev.items():
        print("-" * 80)
        print("%s  %s" % (ds, dev))
        for r in rows[:top]:
            print("%-42s %12s %12s" % ((r["target"] or "(unknown)")[:42], fmt_bytes(r["up"]), fmt_bytes(r["down"])))


def main():
    parser = argparse.ArgumentParser(description="Mihomo multi-device traffic statistics collector (v%s)" % __version__)
    parser.add_argument("--version", action="version", version="%(prog)s " + __version__)
    parser.add_argument("--config", default=os.path.join(SCRIPT_DIR, "config.json"),
                        help="config file path (default: config.json next to the script)")
    parser.add_argument("--db", default=None, help="override the database path")
    parser.add_argument("--report", action="store_true", help="print a report and exit")
    parser.add_argument("--days", type=int, default=7, help="number of days in the report (default: 7)")
    parser.add_argument("--top", type=int, default=15, help="top N destinations per device/day (default: 15)")
    args = parser.parse_args()

    log = logging.getLogger("clash-stats")
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    if sys.stderr is not None:
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        log.addHandler(sh)

    config = load_config(args.config, log)
    base_dir = os.path.dirname(os.path.abspath(args.config))
    db_path = _resolve(args.db or config.get("db") or os.path.join(SCRIPT_DIR, "traffic_stats.db"), base_dir)

    if args.report:
        summarize(db_path, args.days, args.top)
        return

    log_path = _resolve(config.get("log") or os.path.join(SCRIPT_DIR, "traffic_stats.log"), base_dir)
    try:
        fh = logging.handlers.RotatingFileHandler(log_path, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
        fh.setFormatter(fmt)
        log.addHandler(fh)
    except Exception as e:
        log.warning("cannot create log file %s: %s", log_path, e)

    for dev in config.get("devices", []):
        if not dev.get("name") or not dev.get("base_url"):
            log.warning("skipping invalid device config: %s", dev)

    Collector(config, db_path, log).run()


if __name__ == "__main__":
    main()