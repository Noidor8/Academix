"""Persists the shared provider rate and recovery probe in SQLite."""

from collections.abc import Callable
import contextlib
import dataclasses
import sqlite3
import time
import uuid


SCHEMA = """
CREATE TABLE IF NOT EXISTS summary_provider_limit (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    next_call_at REAL NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    open_until REAL NOT NULL DEFAULT 0,
    open_code TEXT NOT NULL DEFAULT 'unavailable',
    probe_token TEXT,
    probe_until REAL NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO summary_provider_limit (id) VALUES (1);
CREATE TABLE IF NOT EXISTS summary_parallel_calls (
    started_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS summary_parallel_calls_started
ON summary_parallel_calls (started_at);
CREATE TABLE IF NOT EXISTS summary_model_health (
    model TEXT PRIMARY KEY,
    failures INTEGER NOT NULL,
    open_until REAL NOT NULL,
    open_code TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS summary_key_cooldown (
    key_id TEXT PRIMARY KEY,
    open_until REAL NOT NULL
);
"""


@dataclasses.dataclass(frozen=True)
class Permit:
    """Describes a granted call, a rate delay, or an active provider pause."""

    delay: float = 0.0
    pause_code: str | None = None
    probe_token: str | None = None


class GenerationLimits:
    """Coordinates calls from workers that use the same main database."""

    def __init__(
        self,
        connect: Callable[
            [], contextlib.AbstractContextManager[sqlite3.Connection]
        ],
    ) -> None:
        self._connect = connect

    def acquire_parallel(
        self, *, model: str, calls_per_minute: int, key_id: str = "",
    ) -> Permit:
        """Reserves one call in a shared rolling minute, allowing bursts."""
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            now = time.time()
            key = conn.execute(
                "SELECT open_until FROM summary_key_cooldown WHERE key_id = ?",
                (key_id,),
            ).fetchone()
            if key and key["open_until"] > now:
                return Permit(key["open_until"] - now, "rate_limit")
            health = conn.execute(
                "SELECT * FROM summary_model_health WHERE model = ?", (model,),
            ).fetchone()
            if health and health["open_until"] > now:
                return Permit(health["open_until"] - now, health["open_code"])
            conn.execute(
                "DELETE FROM summary_parallel_calls WHERE started_at <= ?",
                (now - 60,),
            )
            count, oldest = conn.execute(
                "SELECT count(*), min(started_at) FROM summary_parallel_calls"
            ).fetchone()
            if count >= calls_per_minute:
                return Permit(delay=max(0.001, oldest + 60 - now))
            conn.execute(
                "INSERT INTO summary_parallel_calls VALUES (?)", (now,),
            )
            return Permit()

    def record_parallel(
        self, *, model: str, error_code: str | None,
        failure_threshold: int, cooldown: float, key_id: str = "",
        retry_after: float | None = None,
    ) -> None:
        """Pauses a repeatedly failing model without blocking other models."""
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM summary_model_health WHERE model = ?", (model,),
            ).fetchone()
            now = time.time()
            if key_id and error_code == "rate_limit" and retry_after:
                conn.execute(
                    """INSERT INTO summary_key_cooldown VALUES (?, ?)
                    ON CONFLICT(key_id) DO UPDATE SET
                        open_until = max(open_until, excluded.open_until)""",
                    (key_id, now + retry_after),
                )
            if row and row["open_until"] > now and error_code is not None:
                return
            failures = 0
            if error_code:
                failures = (row["failures"] if row else 0) + 1
            open_until = now + cooldown if failures >= failure_threshold else 0
            conn.execute(
                """INSERT INTO summary_model_health VALUES (?, ?, ?, ?)
                ON CONFLICT(model) DO UPDATE SET failures = excluded.failures,
                    open_until = excluded.open_until, open_code = excluded.open_code
                """,
                (model, failures, open_until, error_code or "unavailable"),
            )

    def acquire(
        self, *, interval: float, probe_lease: float, calls: int = 1,
    ) -> Permit:
        """Reserves capacity for calls starting together, or a single probe."""
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            now = time.time()
            row = self._state(conn)
            paused_until = max(row["open_until"], row["probe_until"])
            if paused_until > now:
                return Permit(paused_until - now, row["open_code"])
            if row["next_call_at"] > now:
                return Permit(row["next_call_at"] - now)

            token = None
            if row["open_until"]:
                token = uuid.uuid4().hex
            conn.execute(
                """UPDATE summary_provider_limit
                SET next_call_at = ?, probe_token = ?, probe_until = ?
                WHERE id = 1""",
                (now + interval * (1 if token else calls), token,
                 now + probe_lease if token else 0),
            )
            return Permit(probe_token=token)

    def record(
        self, permit: Permit, *, error_code: str | None,
        retry_after: float | None, failure_threshold: int, cooldown: float,
    ) -> None:
        """Updates the breaker after a call without closing another probe."""
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = self._state(conn)
            if permit.probe_token is not None:
                if permit.probe_token != row["probe_token"]:
                    return
            elif row["open_until"]:
                # An older in-flight response cannot close an open breaker.
                if error_code and retry_after:
                    conn.execute(
                        """UPDATE summary_provider_limit
                        SET open_until = max(open_until, ?) WHERE id = 1""",
                        (time.time() + retry_after,),
                    )
                return

            failures = row["failures"] + 1 if error_code else 0
            open_until = 0.0
            if error_code:
                delay = retry_after or 0
                if permit.probe_token or failures >= failure_threshold:
                    delay = max(delay, cooldown)
                if error_code == "rate_limit":
                    delay = max(delay, 1.0)
                if delay:
                    open_until = time.time() + delay
            conn.execute(
                """UPDATE summary_provider_limit
                SET failures = ?, open_until = ?, open_code = ?,
                    probe_token = NULL, probe_until = 0
                WHERE id = 1""",
                (failures, open_until, error_code or "unavailable"),
            )

    @staticmethod
    def _state(conn: sqlite3.Connection) -> sqlite3.Row:
        return conn.execute(
            "SELECT * FROM summary_provider_limit WHERE id = 1"
        ).fetchone()
