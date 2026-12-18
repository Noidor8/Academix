"""SQLite persistence for summary generation and Telegram delivery."""

from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, closing, contextmanager
import json
import math
from pathlib import Path
import sqlite3
import time
from typing import Any, Literal, TypeAlias
import uuid


SCHEMA = """
CREATE TABLE IF NOT EXISTS summary_requests (
    request_id TEXT PRIMARY KEY NOT NULL,
    user_id INTEGER NOT NULL,
    delivery_chat_id INTEGER NOT NULL,
    panel_id INTEGER NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    deadline_at REAL NOT NULL,
    queue_deadline_at REAL,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    claimed_at REAL,
    claim_token TEXT,
    lease_until REAL,
    result TEXT,
    delivery_status TEXT NOT NULL DEFAULT 'waiting',
    delivery_retry_at REAL NOT NULL DEFAULT 0,
    delivery_token TEXT,
    delivery_lease_until REAL,
    next_chunk INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS summary_requests_active_user
ON summary_requests (user_id) WHERE status IN ('queued', 'running');
CREATE TABLE IF NOT EXISTS summary_queue_migrations (
    name TEXT PRIMARY KEY NOT NULL
);
"""

_TIMEOUT_RESULT = json.dumps([
    [None, "Сводка заняла слишком много времени. Повторите запрос "
     "или выберите период покороче.", "timeout"]
])

RequestRow: TypeAlias = dict[str, Any]
SubmitOutcome: TypeAlias = Literal[
    "accepted", "duplicate", "conflict", "busy", "full",
]
ResultStatus: TypeAlias = Literal["ready", "partial", "failed"]


def upgrade_schema(conn: sqlite3.Connection) -> None:
    """Preserves pre-existing requests when adding a first-claim deadline."""
    columns = conn.execute("PRAGMA table_info(summary_requests)")
    if not any(row["name"] == "queue_deadline_at" for row in columns):
        conn.execute(
            "ALTER TABLE summary_requests ADD COLUMN queue_deadline_at REAL"
        )


class RequestStore:
    """Stores queue state using the main database's connection factory.

    Times are Unix seconds. Workers supply lease durations and retry times.
    An expired generation lease makes work eligible again until its absolute
    deadline. At the deadline the request fails and queues a timeout notice.
    """

    def __init__(
        self,
        connect: Callable[[], AbstractContextManager[sqlite3.Connection]],
    ) -> None:
        self._connect = connect

    @contextmanager
    def _write(self) -> Iterator[tuple[sqlite3.Connection, float]]:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            yield conn, time.time()

    def import_legacy(
        self, path: Path, *, lifetime_seconds: float, interrupted_text: str,
    ) -> int:
        """Imports the stopped bot's old queue once without changing its file.

        A previously running request needs an explicit retry because the old
        worker may already have called the provider. A conflicting row aborts
        the import along with its migration marker.
        """
        _validate_lease(lifetime_seconds)
        if not path.exists():
            return 0
        with self._write() as (conn, now):
            marker = conn.execute(
                """INSERT INTO summary_queue_migrations (name)
                VALUES ('legacy_requests_v1') ON CONFLICT DO NOTHING"""
            )
            if not marker.rowcount:
                return 0
            with closing(sqlite3.connect(
                path.resolve().as_uri() + "?mode=ro", uri=True,
            )) as source:
                rows = source.execute(
                    """SELECT request_id, user_id, chat_id, panel_id, payload,
                        status, delivery_status, result, next_chunk, retry_at
                    FROM summary_requests ORDER BY rowid"""
                )
                count = 0
                for row in rows:
                    self._import_row(conn, row, now + lifetime_seconds,
                                     interrupted_text)
                    count += 1
                return count

    @staticmethod
    def _import_row(
        conn: sqlite3.Connection, row: tuple[Any, ...], deadline_at: float,
        interrupted_text: str,
    ) -> None:
        request_id, user_id, chat_id, panel_id, payload = row[:5]
        identity = (
            request_id, user_id, chat_id, panel_id,
            json.dumps(json.loads(payload), sort_keys=True, allow_nan=False),
        )
        status, delivery, result, cursor, retry_at = row[5:]
        attempts = 0
        if status == "running":
            status, delivery = "failed", "pending"
            result = json.dumps([[None, interrupted_text, "interrupted"]])
            cursor, retry_at, attempts = 0, 0, 1
        conn.execute(
            """INSERT INTO summary_requests
                (request_id, user_id, delivery_chat_id, panel_id, payload,
                 status, delivery_status, result, next_chunk,
                 delivery_retry_at, deadline_at, attempt_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (*identity, status, delivery, result, cursor, retry_at, deadline_at,
             attempts),
        )

    def submit(
        self,
        request_id: str,
        user_id: int,
        delivery_chat_id: int,
        panel_id: int,
        payload: Mapping[str, Any],
        *,
        deadline_at: float,
        queue_deadline_at: float | None = None,
        capacity: int | None = None,
    ) -> SubmitOutcome:
        """Submits one request for the authenticated user.

        The ID is bound to the owner, delivery address, panel and parameters.
        An exact replay preserves the original deadline and request state.
        A busy user can submit again after their active request ends.

        Raises:
            ValueError: A new request has an invalid or expired deadline.
        """
        parameters = json.dumps(dict(payload), sort_keys=True, allow_nan=False)
        identity = (user_id, delivery_chat_id, panel_id, parameters)
        with self._write() as (conn, now):
            existing = conn.execute(
                """SELECT user_id, delivery_chat_id, panel_id, payload
                FROM summary_requests WHERE request_id = ?""",
                (request_id,),
            ).fetchone()
            if existing is not None:
                if tuple(existing) == identity:
                    return "duplicate"
                return "conflict"
            if not math.isfinite(deadline_at) or deadline_at <= now:
                raise ValueError("The deadline must be finite and future")
            if queue_deadline_at is not None and not (
                now < queue_deadline_at <= deadline_at
            ):
                raise ValueError("Invalid first-claim deadline")
            self._expire_deadlines(conn, now)
            if conn.execute(
                "SELECT 1 FROM summary_requests WHERE user_id = ? "
                "AND status IN ('queued', 'running')", (user_id,),
            ).fetchone():
                return "busy"
            if capacity is not None and conn.execute(
                "SELECT count(*) FROM summary_requests "
                "WHERE status IN ('queued', 'running')"
            ).fetchone()[0] >= capacity:
                return "full"
            inserted = conn.execute(
                """INSERT INTO summary_requests
                    (request_id, user_id, delivery_chat_id, panel_id,
                     payload, deadline_at, queue_deadline_at)
                VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING""",
                (request_id, *identity, deadline_at, queue_deadline_at),
            ).rowcount
            return "accepted" if inserted else "busy"

    def get_status(self, request_id: str, user_id: int) -> str | None:
        """Returns the persisted status only to the request owner."""
        with self._connect() as conn:
            row = conn.execute(
                """SELECT status FROM summary_requests
                WHERE request_id = ? AND user_id = ?""",
                (request_id, user_id),
            ).fetchone()
            return row["status"] if row is not None else None

    def active_status(self, user_id: int) -> str | None:
        """Returns the user's queued or running status, if present."""
        with self._connect() as conn:
            row = conn.execute(
                """SELECT status FROM summary_requests
                WHERE user_id = ? AND status IN ('queued', 'running')""",
                (user_id,),
            ).fetchone()
            return row["status"] if row is not None else None

    def recovery_payload(
        self, request_id: str, user_id: int,
    ) -> dict[str, Any] | None:
        """Returns the owner's parameters for an explicit new request."""
        with self._connect() as conn:
            row = conn.execute(
                """SELECT payload FROM summary_requests
                WHERE request_id = ? AND user_id = ?
                    AND status IN ('failed', 'partial')""",
                (request_id, user_id),
            ).fetchone()
            return json.loads(row["payload"]) if row is not None else None

    def cancel(
        self, user_id: int, request_id: str | None = None,
    ) -> RequestRow | None:
        """Cancels a queued request or detaches a shared-work recipient."""
        with self._write() as (conn, now):
            row = conn.execute(
                """UPDATE summary_requests
                SET status = 'cancelled', delivery_status = 'skipped',
                    claim_token = NULL, lease_until = NULL
                WHERE user_id = ? AND deadline_at > ?
                    AND (? IS NULL OR request_id = ?)
                    AND (status = 'queued' OR (status = 'running' AND EXISTS (
                        SELECT 1 FROM summary_subscriptions
                        WHERE summary_subscriptions.request_id =
                            summary_requests.request_id
                    )))
                RETURNING request_id, delivery_chat_id, panel_id, status""",
                (user_id, now, request_id, request_id),
            ).fetchone()
            return dict(row) if row is not None else None

    @staticmethod
    def _expire_deadlines(conn: sqlite3.Connection, now: float) -> None:
        conn.execute(
            """UPDATE summary_requests
            SET status = 'failed', claim_token = NULL, lease_until = NULL,
                result = ?, delivery_status = 'pending'
            WHERE status IN ('queued', 'running') AND (
                deadline_at <= ? OR
                (status = 'queued' AND attempt_count = 0
                 AND queue_deadline_at <= ?)
            )""",
            (_TIMEOUT_RESULT, now, now),
        )

    def claim(self, *, lease_seconds: float, per_course: bool = False) -> RequestRow | None:
        """Claims the oldest eligible request with decoded input parameters."""
        _validate_lease(lease_seconds)
        with self._write() as (conn, now):
            self._expire_deadlines(conn, now)
            row = conn.execute(
                """UPDATE summary_requests
                SET status = 'running', claimed_at = ?, claim_token = ?,
                    lease_until = min(deadline_at, ? + ? * CASE
                        WHEN ? AND json_valid(payload) AND json_type(payload, '$.selected') = 'array'
                        THEN max(1, json_array_length(payload, '$.selected')) ELSE 1 END),
                    queue_deadline_at = NULL,
                    attempt_count = attempt_count + 1
                WHERE rowid = (
                    SELECT rowid FROM summary_requests
                    WHERE (status = 'queued' AND next_attempt_at <= ?)
                       OR (status = 'running' AND lease_until <= ?)
                    ORDER BY rowid LIMIT 1
                )
                RETURNING request_id, user_id, delivery_chat_id, panel_id,
                    status, payload, claimed_at,
                    claim_token, lease_until, attempt_count, next_attempt_at,
                    deadline_at""",
                (now, uuid.uuid4().hex, now, lease_seconds, per_course, now, now),
            ).fetchone()
            if row is None:
                return None
            return {**dict(row), "payload": json.loads(row["payload"])}

    def renew(
        self, request_id: str, token: str, *, lease_seconds: float,
    ) -> bool:
        """Extends a live generation lease, capped at the request deadline."""
        _validate_lease(lease_seconds)
        with self._write() as (conn, now):
            return bool(conn.execute(
                """UPDATE summary_requests
                SET lease_until = min(deadline_at, max(lease_until, ?))
                WHERE request_id = ? AND status = 'running'
                    AND claim_token = ? AND lease_until > ?""",
                (now + lease_seconds, request_id, token, now),
            ).rowcount)

    def retry(
        self, request_id: str, token: str, *, next_attempt_at: float,
        shared_pending: bool = False,
    ) -> bool:
        """Reschedules a claim within its deadline.

        A subscriber waiting for another worker yields its slot and retains
        its attempt budget and existing shared outcomes.
        """
        if not math.isfinite(next_attempt_at):
            raise ValueError("The next attempt time must be finite")
        with self._write() as (conn, now):
            updated = conn.execute(
                """UPDATE summary_requests
                SET status = 'queued', next_attempt_at = ?,
                    attempt_count = attempt_count - ?,
                    claim_token = NULL, lease_until = NULL
                WHERE request_id = ? AND status = 'running'
                    AND claim_token = ? AND lease_until > ?
                    AND deadline_at > ?""",
                (next_attempt_at, int(shared_pending), request_id, token, now,
                 next_attempt_at),
            ).rowcount
            if updated and not shared_pending:
                conn.execute(
                    "DELETE FROM summary_subscriptions WHERE request_id = ? "
                    "AND work_id IN (SELECT work_id FROM summary_work "
                    "WHERE error_code IS NOT NULL)",
                    (request_id,),
                )
            return bool(updated)

    def complete(
        self, request_id: str, token: str, status: ResultStatus,
        chunks: list[list[int | str | None]],
    ) -> bool:
        """Publishes a terminal outcome and pending delivery atomically.

        Each chunk contains the source chat ID, text and optional error code.
        Returns False when the claim is stale.

        Raises:
            ValueError: The requested status is not a generation outcome.
        """
        if status not in ("ready", "partial", "failed"):
            raise ValueError(f"Invalid generation outcome: {status!r}")
        result = json.dumps(chunks, allow_nan=False)
        with self._write() as (conn, now):
            return bool(conn.execute(
                """UPDATE summary_requests
                SET status = ?, result = ?, delivery_status = 'pending',
                    claim_token = NULL, lease_until = NULL
                WHERE request_id = ? AND status = 'running'
                    AND claim_token = ? AND lease_until > ?""",
                (status, result, request_id, token, now),
            ).rowcount)

    def claim_delivery(self, *, lease_seconds: float) -> RequestRow | None:
        """Claims a due delivery and returns its saved chunks and cursor."""
        _validate_lease(lease_seconds)
        with self._write() as (conn, now):
            row = conn.execute(
                """UPDATE summary_requests
                SET delivery_token = ?, delivery_lease_until = ?
                WHERE rowid = (
                    SELECT rowid FROM summary_requests
                    WHERE delivery_status = 'pending' AND delivery_retry_at <= ?
                        AND (delivery_lease_until IS NULL
                             OR delivery_lease_until <= ?)
                    ORDER BY rowid LIMIT 1
                )
                RETURNING request_id, user_id, delivery_chat_id, panel_id,
                    status, result, next_chunk, delivery_token,
                    delivery_lease_until""",
                (uuid.uuid4().hex, now + lease_seconds, now, now),
            ).fetchone()
            if row is None:
                return None
            return {**dict(row), "result": json.loads(row["result"])}

    def record_chunk(self, request_id: str, token: str, index: int) -> bool:
        """Advances a live delivery cursor after sending exactly this part."""
        with self._write() as (conn, now):
            return bool(conn.execute(
                """UPDATE summary_requests SET next_chunk = next_chunk + 1
                WHERE request_id = ? AND delivery_token = ?
                    AND delivery_lease_until > ? AND next_chunk = ?
                    AND next_chunk < json_array_length(result)""",
                (request_id, token, now, index),
            ).rowcount)

    def renew_delivery(
        self, request_id: str, token: str, *, lease_seconds: float,
    ) -> bool:
        """Extends a live delivery lease before an external operation."""
        _validate_lease(lease_seconds)
        with self._write() as (conn, now):
            return bool(conn.execute(
                """UPDATE summary_requests
                SET delivery_lease_until = max(delivery_lease_until, ?)
                WHERE request_id = ? AND delivery_token = ?
                    AND delivery_lease_until > ?""",
                (now + lease_seconds, request_id, token, now),
            ).rowcount)

    def finish_delivery(
        self, request_id: str, token: str, *, retry_at: float | None = None,
    ) -> bool:
        """Marks a completed send or releases the claim for a later retry.

        The result and cursor survive either outcome. A send acknowledged by
        Telegram before a crash can be repeated if its cursor was not saved.
        """
        if retry_at is not None and not math.isfinite(retry_at):
            raise ValueError("The delivery retry time must be finite")
        status = "sent" if retry_at is None else "pending"
        with self._write() as (conn, now):
            return bool(conn.execute(
                """UPDATE summary_requests
                SET delivery_status = ?, delivery_retry_at = ?,
                    delivery_token = NULL, delivery_lease_until = NULL
                WHERE request_id = ? AND delivery_token = ?
                    AND delivery_lease_until > ?
                    AND (? = 'pending'
                         OR next_chunk = json_array_length(result))
                """,
                (status, retry_at or 0, request_id, token, now, status),
            ).rowcount)


def _validate_lease(lease_seconds: float) -> None:
    if not math.isfinite(lease_seconds) or lease_seconds <= 0:
        raise ValueError("A lease duration must be finite and positive")
