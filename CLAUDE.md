# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

ESP32-S3 telemetry dashboard running on a Raspberry Pi. The ESP32 publishes MQTT messages (currently one numeric value per topic, e.g. `esp32-s3/temperature`, `esp32-s3/humidity`) to a local mosquitto broker; a Flask process subscribes and pushes messages to browsers via Server-Sent Events (SSE); nginx reverse-proxies the dashboard.

Stack: Python 3.11, Flask, paho-mqtt, waitress; vanilla JS/HTML/CSS frontend (no build step, no CDN dependencies).

## Commands

```bash
# First-time setup
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# Development server (Flask dev server, 127.0.0.1:5000; serves templates/static itself)
.venv/bin/python app.py

# Test publisher (default topic sim/esp32/sensor1/telemetry, every 5s)
.venv/bin/python simulate.py
.venv/bin/python simulate.py --topic sim/esp32/device01/telemetry --interval 1

# Production service (waitress on 127.0.0.1:5000, reads .env)
sudo systemctl restart mqtt-dashboard
systemctl status mqtt-dashboard --no-pager
journalctl -u mqtt-dashboard -n 80 --no-pager

# Verify SSE stream (backend or through nginx)
curl -N -m 3 http://127.0.0.1:5000/events | head -6
curl -N -m 3 http://127.0.0.1:8080/events | head -6

# nginx
sudo nginx -t && sudo systemctl reload nginx

# Broker check
mosquitto_sub -h 127.0.0.1 -t 'esp32-s3/#' -v
```

There is no test suite, linter, or formatter configured in this repository.

Restarting the service is required after any change to `app.py` or `.env` (systemd passes `.env` via `EnvironmentFile`, and `app.py` also loads it). Changes to `templates/`, `static/`, `nginx/`, or `systemd/` do not require a service restart (static files are read from disk; a hard refresh may be needed in the browser).

## Architecture

Single-process Flask app (`app.py`):

- On import, `_start_mqtt()` starts a daemon thread with a paho client running `loop_forever(retry_first_connection=True)` (auto-reconnect).
- `on_message` builds a record `{id, topic, payload, json, ts_epoch, ts_iso}`, where `id` is an incrementing sequence number used by the client to deduplicate SSE replay.
- Shared state is guarded by `_lock`:
  - `_latest`: topic -> latest record (drives device cards)
  - `_recent`: newest-first list capped at `MAX_MESSAGES` (drives the history table)
  - `_subscribers`: set of `queue.Queue` objects, one per connected browser
- `GET /events` is the SSE endpoint: sends up to 60 recent records (oldest first) on connect, then live messages from the queue, with a 15s keep-alive comment. `GET /api/status`, `GET /api/messages`, `GET /healthz` are JSON endpoints.
- The Flask app serves the page and static assets directly; nginx is only a reverse proxy.

Frontend (`static/app.js`):

- `EventSource("/events")` receives records; `state.latest` (Map) holds the newest record per topic and `state.seen` deduplicates replayed records across reconnects.
- Records whose topic is `<device>/<metric>` with a numeric payload are grouped into one device card; `METRIC_INFO` maps known metric names to Korean labels and units (`°C`, `%`, `hPa`, ...). Non-numeric payloads and JSON objects fall back to per-topic generic cards; the history table is always per-topic.

Configuration (`.env`, gitignored; `.env.example` is committed):

- `MQTT_TOPIC`: comma-separated topic filters (e.g. `esp32-s3/#,sim/#`). Default `esp32-s3/#` excludes the simulator's `sim/...` topics.
- `MQTT_IGNORE`: comma-separated `fnmatch` globs; matching messages are dropped in the backend and never appear in the UI or history (default excludes relay 2: `*/relay2,*/relay/2`).
- `MQTT_USERNAME` / `MQTT_PASSWORD`: only needed if mosquitto auth is enabled.

Deployment:

- `systemd/mqtt-dashboard.service` runs waitress on `127.0.0.1:5000 --threads=16` as user `dwkim`. The user/paths are hardcoded; adjust if deploying under another account.
- `nginx/mqtt-dashboard.conf` listens on `:8080` and proxies to Flask. SSE requires `proxy_buffering off`, `gzip off`, and long read timeouts.

## Gotchas

- **Do not set hop-by-hop headers** (`Connection`, `Transfer-Encoding`, etc.) on Flask responses. WSGI forbids it; waitress raises `AssertionError: Connection is a "hop-by-hop" header`, which broke `/events` in production. The Flask dev server tolerates it, so this only shows up under waitress.
- SSE through nginx requires buffering disabled; `X-Accel-Buffering: no` is set on the response and `proxy_buffering off` in nginx.
- Recent messages are in-memory only and are cleared when the backend restarts.
- The mosquitto broker currently allows anonymous connections on port 1883 (`/etc/mosquitto/conf.d/remote.conf`); ESP32 firmware must use the Pi's LAN IP, port 1883.
- A fixed MQTT client id shared by two connections causes `Client ... already connected, closing old connection` in the mosquitto log; prefer unique client ids per device.
