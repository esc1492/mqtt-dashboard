# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

ESP32-S3 telemetry dashboard running on a Raspberry Pi. The ESP32 publishes MQTT messages (currently one numeric value per topic, e.g. `esp32-s3/temperature`, `esp32-s3/humidity`) to a local mosquitto broker; a Flask process subscribes, persists messages to SQLite, and pushes them to browsers via Server-Sent Events (SSE); nginx reverse-proxies the dashboard. On startup the backend restores recent history and latest values from the DB, and the frontend draws temperature/humidity trend charts from the persisted data.

Stack: Python 3.11, Flask, paho-mqtt, waitress, built-in `sqlite3`; vanilla JS/HTML/CSS frontend (no build step, no CDN dependencies).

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

# Query persisted history / chart aggregation (since/until accept epoch seconds or ISO 8601)
curl 'http://127.0.0.1:5000/api/history?limit=50'
curl 'http://127.0.0.1:5000/api/history?topic=esp32-s3/temperature&limit=20'
curl 'http://127.0.0.1:5000/api/series?topic=esp32-s3/temperature&points=60'
sqlite3 data/mqtt.db "SELECT datetime(ts,'unixepoch','localtime'), topic, payload FROM messages ORDER BY id DESC LIMIT 20;"

# nginx
sudo nginx -t && sudo systemctl reload nginx

# Broker check
mosquitto_sub -h 127.0.0.1 -t 'esp32-s3/#' -v
```

There is no test suite, linter, or formatter configured in this repository.

Restarting the service is required after any change to `app.py`, `db.py`, or `.env` (systemd passes `.env` via `EnvironmentFile`, and `app.py` also loads it). Changes to `templates/`, `static/`, `nginx/`, or `systemd/` do not require a service restart (static files are read from disk; a hard refresh may be needed in the browser).

## Architecture

### Backend (`app.py`)

- On import: `db.init_db(DB_PATH)` → optional retention purge → `_load_initial_state()` (loads the newest `MAX_MESSAGES` rows into `_recent` and the latest record per topic into `_latest`) → `_start_mqtt()`.
- `_start_mqtt()` starts a daemon thread with a paho client running `loop_forever(retry_first_connection=True)` (auto-reconnect).
- `_on_message` drops topics matching `MQTT_IGNORE`. Retained replays (`msg.retain`) are not stored as measurements (their receipt time is not a measurement time, and storing them creates fake chart points at each restart), but they do update `_latest` and are broadcast/SSE-snapshotted with `state_only: true`, so state topics such as relays still show their current value on the cards (never in the history table).
- Normal messages build a record `{id, topic, payload, json, ts_epoch, ts_iso}`. `id` is the SQLite rowid returned by `db.insert_message()`, used by the client to deduplicate SSE replay and to merge live data with persisted history.
- Shared state is guarded by `_lock`:
  - `_latest`: topic -> latest record (drives device cards)
  - `_recent`: newest-first list capped at `MAX_MESSAGES` (drives the history table)
  - `_subscribers`: set of `queue.Queue` objects, one per connected browser
- `GET /events` is the SSE endpoint: sends up to 60 recent records (oldest first) on connect, then live messages from the queue, with a 15s keep-alive comment. JSON endpoints: `GET /api/status`, `/api/messages`, `/api/history`, `/api/series`, `/healthz`.
- The Flask app serves the page and static assets directly; nginx is only a reverse proxy.

### Export (`exporter.py`)

- When `MQTT_EXPORT_URL` and `MQTT_EXPORT_TOKEN` are set, `_start_exporter()` starts a daemon thread that batches received messages every `MQTT_EXPORT_INTERVAL` seconds (default 15) and POSTs them to the Vercel ingest endpoint with the `X-Ingest-Token: <token>` header.
- Payload contract: `{schema_version, source, sent_at, messages[]}`; each message has `device`, `topic`, `metric`, `kind` (`measurement`/`state`), `value`, `unit`, `payload`, `recorded_at`, `recorded_at_ms`.
- State messages (relays, etc.) are sent only when their payload changes. Measurements are always queued.
- Pending messages are kept in memory (max 5000) and retried on later flushes. `GET /api/status` exposes `export.enabled/interval/pending`.

### Persistence (`db.py`)

- One table `messages(id, topic, payload, value, ts)` with indexes on `(topic, ts)` and `ts`; `value` is populated only for numeric payloads.
- Connections are short-lived per operation (open → execute → close) with `journal_mode=WAL` and `busy_timeout=5000`, so the MQTT callback thread and Flask request threads need no shared connection.
- `GET /api/history` supports `topic` (MQTT-style `#`/`+` translated to SQL `LIKE`), `since`/`until` (epoch seconds or ISO 8601), `limit` (max 1000), and `offset`.
- `db.series()` buckets a time range into `points` buckets and returns `avg`/`min`/`max` per bucket; `GET /api/series` exposes it for the trend charts (max 500 buckets).
- `DB_RETENTION_DAYS > 0` deletes older rows once at startup; `0` keeps everything.

### Frontend (`static/app.js`, `static/style.css`, `templates/index.html`)

- `EventSource("/events")` receives records; `state.latest` (Map) holds the newest record per topic and `state.seen` deduplicates replayed records across reconnects. On load, `loadHistory()` fetches `/api/history?limit=300` and merges it into the table by record id; `loadLatest()` seeds `state.latest` from `/api/messages` so state topics outside the recent-history window (e.g. relays) still render as cards. Records marked `state_only` update the cards but never the history table.
- Records whose topic is `<device>/<metric>` with a numeric payload are grouped into one device card; `METRIC_INFO` maps known metric names to Korean labels and units (`°C`, `%`, `hPa`, ...). Non-numeric payloads and JSON objects fall back to per-topic generic cards; the history table is always per-topic.
- The trend chart sits between the device cards and the history table. For each of `temperature`/`humidity` it discovers topics from `/api/status.topics` (basename match), fetches `/api/series` per topic, and draws an SVG line plus a min/max band. Temperature and humidity use **separate charts with a shared time axis** (they have different units; never put them on one or dual y-axes). Range chips are 1h/6h/24h; charts refresh every 15s and show a crosshair tooltip on hover.

## Configuration

`.env` is gitignored; `.env.example` is committed.

- `MQTT_TOPIC`: comma-separated topic filters (e.g. `esp32-s3/#,sim/#`). Default `esp32-s3/#` excludes the simulator's `sim/...` topics.
- `MQTT_IGNORE`: comma-separated `fnmatch` globs; matching messages are dropped in the backend and never appear in the UI or history (default excludes relay 2: `*/relay2,*/relay/2`). This filters at the backend, not at the broker.
- `MQTT_USERNAME` / `MQTT_PASSWORD`: only needed if mosquitto auth is enabled.
- `DB_PATH` (default `data/mqtt.db`, relative to the project directory) and `DB_RETENTION_DAYS` (`0` = unlimited). `data/` and `*.db*` files are gitignored.
- `MQTT_EXPORT_URL` / `MQTT_EXPORT_TOKEN` enable the Vercel exporter; `MQTT_EXPORT_INTERVAL` (default 15s) and `MQTT_EXPORT_SOURCE` (default hostname) tune it. With no URL/token the exporter is disabled.

## Deployment

- `systemd/mqtt-dashboard.service` runs waitress on `127.0.0.1:5000 --threads=16` as user `dwkim`. The user/paths are hardcoded; adjust if deploying under another account.
- `nginx/mqtt-dashboard.conf` listens on `:8080` and proxies to Flask. SSE requires `proxy_buffering off`, `gzip off`, and long read timeouts.

## Gotchas

- **Do not set hop-by-hop headers** (`Connection`, `Transfer-Encoding`, etc.) on Flask responses. WSGI forbids it; waitress raises `AssertionError: Connection is a "hop-by-hop" header`, which broke `/events` in production. The Flask dev server tolerates it, so this only shows up under waitress.
- SSE through nginx requires buffering disabled; `X-Accel-Buffering: no` is set on the response and `proxy_buffering off` in nginx.
- Retained MQTT messages are intentionally not stored as measurements (see `_on_message`); they only refresh the latest-value cards as `state_only` records. Do not store them as normal measurements or the trend charts will show stale values at each restart.
- Messages are persisted in SQLite; `_recent`/`_latest` are an in-memory cache restored from the DB at startup. Deleting `data/mqtt.db` resets both the DB and, after a restart, the UI history.
- WAL mode means a live backup must include `-wal`/`-shm`, or use `sqlite3 data/mqtt.db ".backup data/backup.db"`.
- The Vercel exporter is disabled unless both `MQTT_EXPORT_URL` and `MQTT_EXPORT_TOKEN` are set. Keep the token in `.env` (gitignored) and the Vercel environment; never send MQTT credentials in the payload.
- The mosquitto broker currently allows anonymous connections on port 1883 (`/etc/mosquitto/conf.d/remote.conf`); ESP32 firmware must use the Pi's LAN IP, port 1883.
- A fixed MQTT client id shared by two connections causes `Client ... already connected, closing old connection` in the mosquitto log; prefer unique client ids per device.
- Chart data is sparse when the ESP32 is offline; the 1h chart can legitimately be empty. The chart shows "선택한 범위에 저장된 데이터가 없습니다." in that case.
