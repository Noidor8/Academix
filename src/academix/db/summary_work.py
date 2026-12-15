"""Coordinates one course generation across independent SQLite workers."""

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import sqlite3
import time
from typing import Any, Literal
import uuid


SCHEMA = """
CREATE TABLE IF NOT EXISTS summary_work (
    work_id INTEGER PRIMARY KEY,
    chat_id INTEGER NOT NULL,
    request_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    token TEXT,
    lease_until REAL NOT NULL,
    result_json TEXT,
    error_code TEXT,
    retry_at REAL,
    CHECK (
        (token IS NOT NULL AND result_json IS NULL AND error_code IS NULL)
        OR (token IS NULL AND ((result_json IS NULL) != (error_code IS NULL)))
    )
);
CREATE UNIQUE INDEX IF NOT EXISTS summary_work_active_key
ON summary_work (chat_id, request_key, revision) WHERE token IS NOT NULL;
CREATE TABLE IF NOT EXISTS summary_subscriptions (
    request_id TEXT NOT NULL REFERENCES summary_requests (request_id),
    work_id INTEGER NOT NULL REFERENCES summary_work (work_id),
    PRIMARY KEY (request_id, work_id)
);
"""


@dataclass(frozen=True)
class Decision:
    """Describes the next step for one subscriber."""

    state: Literal["owner", "wait", "ready", "failed", "refresh", "inactive"]
    work_id: int | None = None
    token: str | None = None
    result: dict[str, Any] | None = None
    error_code: str | None = None
    retry_at: float | None = None


def upgrade_schema(conn: sqlite3.Connection) -> None:
    """Preserves shared outcomes when adding provider retry timestamps."""
    columns = conn.execute("PRAGMA table_info(summary_work)")
    if not any(row["name"] == "retry_at" for row in columns):
        conn.execute("ALTER TABLE summary_work ADD COLUMN retry_at REAL")



def current_revision(conn: sqlite3.Connection, chat_id: int) -> int:
    """Reads the message revision inside the caller's transaction."""
    row = conn.execute(
        "SELECT revision FROM summary_revisions WHERE chat_id = ?", (chat_id,)
    ).fetchone()
    return 0 if row is None else row["revision"]


def read_cache(
    conn: sqlite3.Connection, chat_id: int, key: str, revision: int,
) -> dict[str, Any] | None:
    """Reads a versioned cache entry inside the caller's transaction."""
    cached = conn.execute(
        "SELECT result_json, created_at_utc FROM summary_cache "
        "WHERE chat_id = ? AND request_key = ? AND revision = ?",
        (chat_id, key, revision),
    ).fetchone()
    if cached is None:
        return None
    result = json.loads(cached["result_json"])
    result["cached_at_utc"] = cached["created_at_utc"]
    return result


def publish_cache(
    conn: sqlite3.Connection, chat_id: int, key: str, revision: int,
    encoded: str,
) -> bool:
    """Publishes current input inside the caller's immediate transaction."""
    if revision != current_revision(conn, chat_id):
        return False
    return bool(conn.execute(
        "INSERT INTO summary_cache VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT (chat_id, request_key) DO UPDATE SET "
        "revision = excluded.revision, result_json = excluded.result_json, "
        "created_at_utc = excluded.created_at_utc "
        "WHERE summary_cache.revision != excluded.revision",
        (chat_id, key, revision, encoded,
         datetime.now(timezone.utc).isoformat()),
    ).rowcount)


class SummaryWorkStore:
    """Persists shared work and links each subscriber to its own D2 request."""

    def __init__(
        self, connect: Callable[[], AbstractContextManager[sqlite3.Connection]],
    ) -> None:
        self._connect = connect

    def join(
        self, request_id: str, claim_token: str, chat_id: int, key: str,
        revision: int, *, lease_seconds: float,
    ) -> Decision:
        """Joins matching work and grants one caller a recoverable lease.

        The caller supplies its live D2 claim and an already authorized chat.
        A prior subscription can retrieve its terminal outcome. New requests
        can join active work or use a current cache entry.
        """
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("A lease duration must be finite and positive")
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            now = time.time()
            if conn.execute(
                "SELECT 1 FROM summary_requests WHERE request_id = ? "
                "AND claim_token = ? AND status = 'running' "
                "AND lease_until > ?",
                (request_id, claim_token, now),
            ).fetchone() is None:
                return Decision("inactive")
            work = conn.execute(
                """SELECT summary_work.* FROM summary_work
                JOIN summary_subscriptions USING (work_id)
                WHERE request_id = ? AND chat_id = ?
                  AND request_key = ? AND revision = ?
                ORDER BY work_id DESC LIMIT 1""",
                (request_id, chat_id, key, revision),
            ).fetchone()
            if work is not None:
                return self._resume(conn, work, now, lease_seconds)
            if revision != current_revision(conn, chat_id):
                return Decision("refresh")
            result = read_cache(conn, chat_id, key, revision)
            if result is not None:
                return Decision("ready", result=result)
            return self._subscribe(
                conn, request_id, (chat_id, key, revision), now, lease_seconds
            )

    def _subscribe(
        self, conn: sqlite3.Connection, request_id: str,
        identity: tuple[int, str, int], now: float, lease_seconds: float,
    ) -> Decision:
        work = conn.execute(
            "SELECT * FROM summary_work WHERE chat_id = ? AND request_key = ? "
            "AND revision = ? AND token IS NOT NULL", identity,
        ).fetchone()
        if work is None:
            token = uuid.uuid4().hex
            work_id = conn.execute(
                "INSERT INTO summary_work "
                "(chat_id, request_key, revision, token, lease_until) "
                "VALUES (?, ?, ?, ?, ?) RETURNING work_id",
                (*identity, token, now + lease_seconds),
            ).fetchone()["work_id"]
            decision = Decision("owner", work_id, token)
        else:
            work_id = work["work_id"]
            decision = self._resume(conn, work, now, lease_seconds)
        conn.execute(
            "INSERT INTO summary_subscriptions (request_id, work_id) "
            "VALUES (?, ?)",
            (request_id, work_id),
        )
        return decision

    @staticmethod
    def _resume(
        conn: sqlite3.Connection, work: sqlite3.Row, now: float,
        lease_seconds: float,
    ) -> Decision:
        if work["result_json"] is not None:
            return Decision("ready", result=json.loads(work["result_json"]))
        if work["error_code"] is not None:
            return Decision(
                "failed", error_code=work["error_code"],
                retry_at=work["retry_at"],
            )
        if work["lease_until"] > now:
            return Decision("wait")
        token = uuid.uuid4().hex
        work_id = work["work_id"]
        conn.execute(
            "UPDATE summary_work SET token = ?, lease_until = ? "
            "WHERE work_id = ?",
            (token, now + lease_seconds, work_id),
        )
        return Decision("owner", work_id, token)

    def finish(
        self, work_id: int, token: str, *,
        result: Mapping[str, Any] | None = None, error_code: str | None = None,
        cacheable: bool = False, retry_at: float | None = None,
    ) -> bool:
        """Publishes an outcome once and optionally updates the current cache.

        The generation lease is independent of every recipient's D2 claim.
        """
        if (result is None) == (error_code is None):
            raise ValueError("Provide exactly one shared generation outcome")
        encoded = None if result is None else json.dumps(
            dict(result), ensure_ascii=False, allow_nan=False,
        )
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "UPDATE summary_work SET token = NULL, result_json = ?, "
                "error_code = ?, retry_at = ? "
                "WHERE work_id = ? AND token = ? "
                "AND lease_until > ? "
                "RETURNING chat_id, request_key, revision",
                (encoded, error_code, retry_at, work_id, token, time.time()),
            ).fetchone()
            if row is None:
                return False
            if cacheable and encoded is not None:
                publish_cache(
                    conn, row["chat_id"], row["request_key"], row["revision"],
                    encoded,
                )
            return True
