# mihomo-traffic-stats

A multi-device Mihomo/Clash traffic statistics collector. It periodically polls
the external controller API (`GET /connections`) of every device running a
mihomo core and attributes traffic by **device × date × destination domain/IP**,
answering two questions: *which device used how much traffic on day X*, and
*which domain / IP actually consumed it*.

## Why

Proxy providers usually only show the aggregate daily usage, while clients
(Clash Verge, Clash Meta for Android, ...) keep no historical traffic detail.
When a 20–40 GB spike shows up on some random day, it is hard to find the
culprit. This tool treats the mihomo instance on each device as the data
source — the built-in external controller API is already an agent, so **no
extra program needs to run on the monitored devices** — and a single always-on
machine (the conductor) polls, stores and reports.

## Architecture

```
┌──────────────┐         tailnet / LAN          ┌──────────────────────┐
│  Windows PC  │◄────────────────────────────────┐ │   Server (conductor) │
│  mihomo:9097 │   HTTP GET /connections          │ │  clash_traffic_stats │
├──────────────┤                                  ├┤  .py                 │
│  Android     │◄─────────────────────────────────┘ │  + SQLite           │
│ mihomo:9090  │                                    └──────────────────────┘
├──────────────┤
│  Laptop      │
└──────────────┘
```

The conductor polls each device's controller once every `poll_interval`
seconds over Tailscale (or any LAN).

## Two layers of statistics

1. **Device level**: samples of the `downloadTotal` / `uploadTotal` cumulative
   counters (every ~60s by default), attributed per device per day from the
   deltas between consecutive samples;
2. **Connection level**: per-connection `upload`/`download` deltas accumulated
   by connection id (flushed every ~30s), aggregated by device × day × target
   to pinpoint the destination.

## Quick start

Requirements: Python 3.8+ (standard library only).

1. **On each device**: enable the mihomo `external-controller` and set a
   `secret`. Prefer binding it to the device's own tailnet IP
   (e.g. `100.x.y.z:9090`) instead of `0.0.0.0` so the control API is not
   exposed to the local LAN; the `secret` is mandatory, otherwise anyone can
   change your proxy config.
2. Put the script on any always-on machine. First run auto-creates
   `config.json`:

   ```bash
   python3 clash_traffic_stats.py
   ```

3. Edit the `devices` list in `config.json` with each device's `base_url` and
   `secret`; set `enabled: false` for devices you do not want to collect.
4. After some runtime, print a report:

   ```bash
   python3 clash_traffic_stats.py --report --days 30 --top 20
   ```

## Configuration

| Field | Default | Description |
|---|---|---|
| `poll_interval_sec` | 2 | `/connections` poll interval (seconds) |
| `sample_interval_sec` | 60 | device counter sampling interval (seconds) |
| `flush_interval_sec` | 30 | connection delta flush interval (seconds) |
| `request_timeout_sec` | 5 | HTTP request timeout |
| `retention_days` | 30 | keep detail rows this many days, then prune automatically |
| `maintenance_interval_sec` | 21600 | how often to prune old rows and reclaim space (seconds, 6h) |
| `db` | `./traffic_stats.db` | SQLite path |
| `log` | `./traffic_stats.log` | log path (rotating, 5MB×3) |
| `devices[]` | — | `name` display name; `base_url` e.g. `http://100.x.y.z:9090`; `secret` controller API key; `enabled` collect or not |

## Run as a persistent service

Linux (systemd, sample at `clash-traffic-stats.service`; adjust `User` and
paths to your environment):

```bash
sudo install -m 644 clash-traffic-stats.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now clash-traffic-stats
```

On Windows, use NSSM or Task Scheduler (`pythonw.exe`) to run it in the
background.

## Smoke test

`test/mock_server.py` simulates a mihomo `/connections` response. With the
short-interval config in `test/smoke_config.json`, run for a few seconds and
print a report to validate the whole pipeline before wiring real devices:

```bash
python3 test/mock_server.py &          # listens on 127.0.0.1:9090
sleep 1
timeout -s INT 8 python3 clash_traffic_stats.py --config test/smoke_config.json
python3 clash_traffic_stats.py --config test/smoke_config.json --report --days 1
```

## Data retention & maintenance

Detail rows (`conn_deltas`) and device counter samples older than
`retention_days` are pruned automatically: once at startup and then every
`maintenance_interval_sec`. The database uses **incremental auto-vacuum**, so
pruned space is returned to the filesystem instead of leaving dead pages, and
the file stops growing once the retention window is reached. A plain index on
`ts` keeps the `--report` scan narrow. With defaults, one device's detail table
stays in the tens of thousands of rows per day; raise `retention_days` only if
you really want long history — DB size and report time grow with it.

## Known limitations

- `/connections` only returns connections that are **currently alive**; short
  connections that open and close between polls only count in the device-level
  counters and cannot be attributed per destination. The default 2s poll
  interval keeps the error small.
- A mihomo core restart (counters reset to zero) makes that time span
  unattributable per day.
- Reports are bucketed by the **local timezone of the machine running the
  collector**.

## License

[MIT](./LICENSE)