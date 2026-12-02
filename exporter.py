#!/usr/bin/env python3
"""Vercel ingest exporter.

수신 기록을 일정 간격으로 묶어 JSON 배치로 POST 한다.
MQTT_EXPORT_URL / MQTT_EXPORT_TOKEN 이 없으면 app.py 에서 생성하지 않는다.
"""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from datetime import datetime

UNIT_BY_METRIC = {
    "temperature": "°C",
    "temp": "°C",
    "humidity": "%",
    "hum": "%",
    "pressure": "hPa",
    "rssi": "dBm",
    "co2": "ppm",
    "battery": "%",
    "voltage": "V",
}

MAX_PENDING = 5000
MAX_BATCH = 500


def _now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def build_message(record: dict) -> dict:
    """로컬 레코드를 홈페이지 전송용 메시지 한 건으로 변환."""
    topic = record["topic"]
    device, sep, metric = topic.partition("/")
    parsed = record.get("json")
    is_number = isinstance(parsed, (int, float)) and not isinstance(parsed, bool)
    value = float(parsed) if is_number else None
    kind = "measurement" if is_number else "state"

    return {
        "device": device,
        "topic": topic,
        "metric": metric if sep else None,
        "kind": kind,
        "value": value,
        "unit": UNIT_BY_METRIC.get(metric) if is_number else None,
        "payload": record["payload"],
        "recorded_at": record["ts_iso"],
        "recorded_at_ms": int(round(record["ts_epoch"] * 1000)),
    }


def build_payload(
    messages: list[dict], source: str, sent_at: str | None = None
) -> dict:
    return {
        "schema_version": 1,
        "source": source,
        "sent_at": sent_at or _now_iso(),
        "messages": messages,
    }


class Exporter:
    def __init__(self, url: str, token: str, source: str, interval: float = 15.0):
        self.url = url
        self.token = token
        self.source = source
        self.interval = max(1.0, float(interval))
        self._pending: list[dict] = []
        self._last_state: dict[str, str] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._error_logged = False
        self._sent_any = False

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    def enqueue(self, record: dict) -> None:
        try:
            message = build_message(record)
        except (KeyError, TypeError, ValueError) as exc:
            print(f"[export] skip malformed record: {exc}", flush=True)
            return

        with self._lock:
            if message["kind"] == "state":
                # 릴레이 OFF/ON 같은 상태값은 "바뀔 때만" 보낸다.
                if self._last_state.get(message["topic"]) == message["payload"]:
                    return
                self._last_state[message["topic"]] = message["payload"]

            self._pending.append(message)
            if len(self._pending) > MAX_PENDING:
                del self._pending[: len(self._pending) - MAX_PENDING]

    def flush(self) -> bool:
        with self._lock:
            if not self._pending:
                return True
            batch = self._pending[:MAX_BATCH]

        payload = build_payload(batch, self.source)
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            self.url,
            data=data,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "X-Ingest-Token": self.token,
                "User-Agent": "mqtt-dashboard-exporter/1",
            },
        )

        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                ok = 200 <= response.status < 300
        except (urllib.error.URLError, OSError) as exc:
            if not self._error_logged:
                print(f"[export] POST failed: {exc}", flush=True)
                self._error_logged = True
            return False

        if not ok:
            if not self._error_logged:
                print("[export] POST returned non-2xx", flush=True)
                self._error_logged = True
            return False

        with self._lock:
            sent_ids = {id(message) for message in batch}
            self._pending = [
                message for message in self._pending if id(message) not in sent_ids
            ]

        if not self._sent_any:
            print(f"[export] first batch sent: {len(batch)} messages", flush=True)
            self._sent_any = True

        if self._error_logged:
            print("[export] POST recovered", flush=True)
            self._error_logged = False
        return True

    def start(self) -> None:
        threading.Thread(
            target=self._run, daemon=True, name="mqtt-exporter"
        ).start()

    def stop(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                self.flush()
            except Exception as exc:  # noqa: BLE001 - 백그라운드 루프는 유지
                print(f"[export] flush error: {exc}", flush=True)
