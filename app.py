#!/usr/bin/env python3
"""ESP32-S3 MQTT dashboard backend.

- mosquitto 브로커를 구독(paho-mqtt)
- 수신 메시지를 브라우저로 SSE(Server-Sent Events) 푸시
- 최신 값/최근 기록을 REST API로도 제공

실행:
    python app.py                      # 개발용 (Flask dev server)
    waitress-serve --listen=127.0.0.1:5000 app:app   # 운영용
"""

from __future__ import annotations

import json
import os
import queue
import socket
import threading
import time
from datetime import datetime
from fnmatch import fnmatch

from flask import Flask, Response, jsonify, render_template, request
# Pylance가 시스템 파이썬으로 해석할 때 나오는 false positive.
# 런타임은 .venv를 사용하며 paho-mqtt가 정상 설치되어 있다.
import paho.mqtt.client as mqttlib  # pyright: ignore[reportMissingModuleSource]

import db
from exporter import Exporter

# ---------------------------------------------------------------------------
# 설정 (.env 파일을 읽되, 이미 있는 환경변수를 우선함)
# ---------------------------------------------------------------------------


def _load_dotenv(path: str) -> None:
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            os.environ.setdefault(key, value)


_load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPICS = [
    topic.strip()
    for topic in os.getenv("MQTT_TOPIC", "esp32/#").split(",")
    if topic.strip()
] or ["#"]
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))
# 수신은 하되 화면/기록에서 제외할 토픽 패턴 (fnmatch 글롭, 쉼표 구분)
MQTT_IGNORE = [
    pattern.strip()
    for pattern in os.getenv("MQTT_IGNORE", "").split(",")
    if pattern.strip()
]
MQTT_USERNAME = os.getenv("MQTT_USERNAME") or None
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD") or None
MQTT_CLIENT_ID = os.getenv("MQTT_CLIENT_ID", "pi-mqtt-dashboard")
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "300"))

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_db_path_env = os.getenv("DB_PATH", "data/mqtt.db")
DB_PATH = (
    _db_path_env
    if os.path.isabs(_db_path_env)
    else os.path.join(BASE_DIR, _db_path_env)
)
DB_RETENTION_DAYS = int(os.getenv("DB_RETENTION_DAYS", "0"))

# Vercel/Supabase 홈페이지로 보낼 배치 (비어 있으면 비활성화)
EXPORT_URL = os.getenv("MQTT_EXPORT_URL", "").strip()
EXPORT_TOKEN = os.getenv("MQTT_EXPORT_TOKEN", "").strip()
try:
    EXPORT_INTERVAL = float(os.getenv("MQTT_EXPORT_INTERVAL", "15"))
except ValueError:
    EXPORT_INTERVAL = 15.0
EXPORT_SOURCE = os.getenv("MQTT_EXPORT_SOURCE", "").strip() or socket.gethostname()

# ---------------------------------------------------------------------------
# 상태 저장소
# ---------------------------------------------------------------------------

_lock = threading.Lock()
_subscribers: set[queue.Queue] = set()
_latest: dict[str, dict] = {}
_recent: list[dict] = []

_state = {
    "connected": False,
    "last_error": None,
    "messages_total": 0,
    "started_at": time.time(),
}

_exporter: Exporter | None = None


def _now_iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch).astimezone().isoformat(timespec="seconds")


def _make_record(topic: str, payload_text: str, parsed) -> dict:
    epoch = time.time()
    try:
        row_id = db.insert_message(topic, payload_text, parsed, epoch)
    except Exception as exc:  # DB 장애가 있어도 라이브 표시는 유지
        print(f"[db] insert failed: {exc}", flush=True)
        row_id = int(epoch * 1000)

    return {
        "id": row_id,
        "topic": topic,
        "payload": payload_text,
        "json": parsed,
        "ts_epoch": epoch,
        "ts_iso": _now_iso(epoch),
    }


def _is_ignored(topic: str) -> bool:
    return any(fnmatch(topic, pattern) for pattern in MQTT_IGNORE)


def _broadcast(record: dict) -> None:
    data = json.dumps(record, ensure_ascii=False)
    with _lock:
        targets = list(_subscribers)
    for q in targets:
        try:
            q.put_nowait(data)
        except queue.Full:
            # 느린 클라이언트: 가장 오래된 메시지를 버리고 최신 것을 넣음
            try:
                q.get_nowait()
                q.put_nowait(data)
            except (queue.Empty, queue.Full):
                pass


# ---------------------------------------------------------------------------
# MQTT
# ---------------------------------------------------------------------------


def _on_connect(client, userdata, flags, reason_code, properties=None):
    if hasattr(reason_code, "is_failure"):
        ok = not reason_code.is_failure
        rc = getattr(reason_code, "value", 0 if ok else 1)
    else:
        rc = int(reason_code)
        ok = rc == 0

    with _lock:
        _state["connected"] = ok
        _state["last_error"] = None if ok else f"CONNACK rc={rc}"

    if ok:
        client.subscribe([(topic, MQTT_QOS) for topic in MQTT_TOPICS])


def _on_disconnect(client, userdata, *args):
    with _lock:
        _state["connected"] = False


def _on_message(client, userdata, msg):
    if _is_ignored(msg.topic):
        return

    payload_text = msg.payload.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(payload_text)
    except (ValueError, TypeError):
        parsed = None

    if msg.retain:
        # 구독 시 브로커가 재전송하는 retained 메시지는 새 "측정 기록"이 아니므로
        # DB/차트/기록 표에는 저장하지 않는다. 다만 릴레이 상태처럼 현재 상태를
        # 알려주는 값이므로 최신값 카드/토픽 목록에는 반영한다.
        epoch = time.time()
        record = {
            "id": None,
            "topic": msg.topic,
            "payload": payload_text,
            "json": parsed,
            "ts_epoch": epoch,
            "ts_iso": _now_iso(epoch),
            "state_only": True,
        }
        with _lock:
            _latest[msg.topic] = record
        if _exporter:
            _exporter.enqueue(record)
        _broadcast(record)
        return

    record = _make_record(msg.topic, payload_text, parsed)
    with _lock:
        _latest[msg.topic] = record
        _recent.insert(0, record)
        del _recent[MAX_MESSAGES:]
        _state["messages_total"] += 1
    if _exporter:
        _exporter.enqueue(record)
    _broadcast(record)


def _build_client():
    try:
        client = mqttlib.Client(
            mqttlib.CallbackAPIVersion.VERSION2, client_id=MQTT_CLIENT_ID
        )
    except AttributeError:  # paho-mqtt 1.x
        client = mqttlib.Client(client_id=MQTT_CLIENT_ID)

    client.on_connect = _on_connect
    client.on_disconnect = _on_disconnect
    client.on_message = _on_message
    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    return client


def _start_mqtt() -> None:
    client = _build_client()

    def worker():
        while True:
            try:
                client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
                # 자동 재접속하며 블로킹
                client.loop_forever(retry_first_connection=True)
            except Exception as exc:  # noqa: BLE001 - 재시도가 목적
                with _lock:
                    _state["connected"] = False
                    _state["last_error"] = f"{type(exc).__name__}: {exc}"
                time.sleep(5)

    threading.Thread(target=worker, daemon=True, name="mqtt-worker").start()


def _start_exporter() -> None:
    global _exporter
    if not EXPORT_URL or not EXPORT_TOKEN:
        print(
            "[export] disabled (MQTT_EXPORT_URL/MQTT_EXPORT_TOKEN not set)",
            flush=True,
        )
        return
    _exporter = Exporter(EXPORT_URL, EXPORT_TOKEN, EXPORT_SOURCE, EXPORT_INTERVAL)
    _exporter.start()
    print(
        f"[export] enabled -> {EXPORT_URL} every {EXPORT_INTERVAL:g}s",
        flush=True,
    )


def _load_initial_state() -> None:
    """재시작 후에도 최근 기록/최신값이 보이도록 DB에서 복원."""
    recent = db.recent_messages(MAX_MESSAGES)
    total = db.count()
    with _lock:
        _recent.clear()
        _recent.extend(recent)
        _latest.clear()
        for rec in recent:  # newest first
            _latest.setdefault(rec["topic"], rec)
        _state["messages_total"] = total


# ---------------------------------------------------------------------------
# Flask 앱
# ---------------------------------------------------------------------------

app = Flask(__name__)


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/events")
def events():
    q: queue.Queue = queue.Queue(maxsize=200)
    with _lock:
        _subscribers.add(q)
        snapshot = list(_recent[:60])
        snapshot_ids = {
            rec["id"] for rec in snapshot if rec.get("id") is not None
        }
        # 최근 기록에 없는 토픽별 최신값(예: retained 릴레이 상태)도 상태 전용으로 보낸다.
        extra_latest = [
            {**rec, "state_only": True}
            for rec in _latest.values()
            if rec.get("id") is None or rec["id"] not in snapshot_ids
        ]

    def stream():
        try:
            yield "retry: 3000\n\n"
            yield ": connected\n\n"
            # 스냅샷은 오래된 것부터 보내야 클라이언트가 위에서부터 최신순으로 쌓임
            for rec in reversed(snapshot):
                yield "data: " + json.dumps(rec, ensure_ascii=False) + "\n\n"
            for rec in extra_latest:
                yield "data: " + json.dumps(rec, ensure_ascii=False) + "\n\n"
            while True:
                try:
                    data = q.get(timeout=15)
                except queue.Empty:
                    yield ": keep-alive\n\n"
                    continue
                yield "data: " + data + "\n\n"
        finally:
            with _lock:
                _subscribers.discard(q)

    return Response(
        stream(),
        mimetype="text/event-stream",
        # 주의: WSGI 앱은 hop-by-hop 헤더(Connection, Transfer-Encoding 등)를
        # 직접 설정할 수 없습니다(waitress가 AssertionError 발생). SSE는 위 헤더 없이도
        # nginx(proxy_buffering off) 경유로 정상 스트리밍됩니다.
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/status")
def api_status():
    with _lock:
        return jsonify(
            {
                "connected": _state["connected"],
                "last_error": _state["last_error"],
                "broker": f"{MQTT_HOST}:{MQTT_PORT}",
                "topic": ", ".join(MQTT_TOPICS),
                "ignored": MQTT_IGNORE,
                "client_id": MQTT_CLIENT_ID,
                "db_path": DB_PATH,
                "messages_total": _state["messages_total"],
                "export": {
                    "enabled": _exporter is not None,
                    "url": EXPORT_URL or None,
                    "interval": EXPORT_INTERVAL,
                    "pending": _exporter.pending_count() if _exporter else 0,
                },
                "uptime_seconds": int(time.time() - _state["started_at"]),
                "topics": sorted(_latest.keys()),
                "subscribers": len(_subscribers),
            }
        )


@app.get("/api/messages")
def api_messages():
    with _lock:
        return jsonify(
            {
                "latest": _latest,
                "recent": _recent,
            }
        )


def _parse_ts(value):
    if not value:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        pass
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        return None


@app.get("/api/history")
def api_history():
    topic = request.args.get("topic") or None
    since = _parse_ts(request.args.get("since"))
    until = _parse_ts(request.args.get("until"))

    try:
        limit = max(1, min(int(request.args.get("limit", "200")), 1000))
    except ValueError:
        limit = 200
    try:
        offset = max(0, int(request.args.get("offset", "0")))
    except ValueError:
        offset = 0

    messages = db.query_history(
        topic=topic, since=since, until=until, limit=limit, offset=offset
    )
    return jsonify(
        {
            "count": len(messages),
            "limit": limit,
            "offset": offset,
            "messages": messages,
        }
    )


@app.get("/api/series")
def api_series():
    topic = request.args.get("topic")
    if not topic:
        return jsonify({"error": "topic is required"}), 400

    until = _parse_ts(request.args.get("until"))
    if until is None:
        until = time.time()
    since = _parse_ts(request.args.get("since"))
    if since is None or since >= until:
        since = until - 3600

    try:
        points = int(request.args.get("points", "120"))
    except ValueError:
        points = 120
    points = max(2, min(points, 500))

    data = db.series(topic, since, until, points)
    return jsonify(
        {
            "topic": topic,
            "since": since,
            "until": until,
            "points": data,
        }
    )


@app.get("/healthz")
def healthz():
    return jsonify({"ok": True})


db.init_db(DB_PATH)
if DB_RETENTION_DAYS > 0:
    db.purge_older_than(DB_RETENTION_DAYS)
_load_initial_state()
_start_exporter()
_start_mqtt()


if __name__ == "__main__":
    app.run(
        host=os.getenv("DASHBOARD_HOST", "127.0.0.1"),
        port=int(os.getenv("DASHBOARD_PORT", "5000")),
        threaded=True,
        debug=False,
    )
