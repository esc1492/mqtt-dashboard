"""SQLite persistence for MQTT messages.

파일당 연결을 짧게 열고 닫는 방식(짧은 트랜잭션 + WAL)이라
저빈도 MQTT 트래픽에서 스레드 안전하게 동작합니다.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from contextlib import closing
from datetime import datetime

_db_path: str | None = None


def init_db(path: str) -> None:
    global _db_path
    _db_path = path
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with closing(_connect()) as conn, conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS messages (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                topic   TEXT NOT NULL,
                payload TEXT NOT NULL,
                value   REAL,
                ts      REAL NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_messages_topic_ts ON messages(topic, ts)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts)")


def _connect() -> sqlite3.Connection:
    if _db_path is None:
        raise RuntimeError("init_db() must be called before using the database")
    conn = sqlite3.connect(_db_path, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def _numeric_value(parsed) -> float | None:
    if isinstance(parsed, bool):
        return None
    if isinstance(parsed, (int, float)):
        return float(parsed)
    return None


def insert_message(topic: str, payload: str, parsed, ts: float) -> int:
    with closing(_connect()) as conn, conn:
        cur = conn.execute(
            "INSERT INTO messages (topic, payload, value, ts) VALUES (?, ?, ?, ?)",
            (topic, payload, _numeric_value(parsed), ts),
        )
        return int(cur.lastrowid)


def _row_to_record(row: sqlite3.Row) -> dict:
    payload = row["payload"]
    try:
        parsed = json.loads(payload)
    except (ValueError, TypeError):
        parsed = None
    return {
        "id": row["id"],
        "topic": row["topic"],
        "payload": payload,
        "json": parsed,
        "value": row["value"],
        "ts_epoch": row["ts"],
        "ts_iso": datetime.fromtimestamp(row["ts"]).astimezone().isoformat(
            timespec="seconds"
        ),
    }


def recent_messages(limit: int = 300) -> list[dict]:
    with closing(_connect()) as conn:
        rows = conn.execute(
            "SELECT * FROM messages ORDER BY ts DESC, id DESC LIMIT ?", (limit,)
        ).fetchall()
    return [_row_to_record(r) for r in rows]


def _topic_pattern(topic: str) -> str:
    """MQTT 토픽 필터를 SQL LIKE 패턴으로 변환 (#, + 지원)."""
    escaped = topic.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return escaped.replace("#", "%").replace("+", "%")


def query_history(
    topic: str | None = None,
    since: float | None = None,
    until: float | None = None,
    limit: int = 200,
    offset: int = 0,
) -> list[dict]:
    clauses: list[str] = []
    params: list = []
    if topic:
        clauses.append("topic LIKE ? ESCAPE '\\'")
        params.append(_topic_pattern(topic))
    if since is not None:
        clauses.append("ts >= ?")
        params.append(since)
    if until is not None:
        clauses.append("ts <= ?")
        params.append(until)

    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"SELECT * FROM messages {where} ORDER BY ts DESC, id DESC LIMIT ? OFFSET ?"
    params.extend([limit, offset])

    with closing(_connect()) as conn:
        rows = conn.execute(sql, params).fetchall()
    return [_row_to_record(r) for r in rows]


def series(topic: str, since: float, until: float, points: int = 120) -> list[dict]:
    """차트용 시계열 집계: 시간 범위를 points 개 버킷으로 나눠 avg/min/max 반환."""
    points = max(2, min(int(points), 500))
    span = max(until - since, 1e-6)
    bucket = span / points
    pattern = _topic_pattern(topic)

    sql = """
        SELECT CAST((ts - ?) / ? AS INTEGER) AS b,
               AVG(value) AS avg_value,
               MIN(value) AS min_value,
               MAX(value) AS max_value,
               COUNT(*)   AS n
        FROM messages
        WHERE topic LIKE ? ESCAPE '\\'
          AND ts >= ? AND ts <= ?
          AND value IS NOT NULL
        GROUP BY b
        ORDER BY b
    """
    params = (since, bucket, pattern, since, until)

    with closing(_connect()) as conn:
        rows = conn.execute(sql, params).fetchall()

    return [
        {
            "t": since + int(row["b"]) * bucket,
            "avg": row["avg_value"],
            "min": row["min_value"],
            "max": row["max_value"],
            "n": row["n"],
        }
        for row in rows
    ]


def count() -> int:
    with closing(_connect()) as conn:
        return int(conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0])


def purge_older_than(days: int) -> int:
    if days <= 0:
        return 0
    cutoff = time.time() - days * 86400
    with closing(_connect()) as conn, conn:
        cur = conn.execute("DELETE FROM messages WHERE ts < ?", (cutoff,))
        return int(cur.rowcount)
