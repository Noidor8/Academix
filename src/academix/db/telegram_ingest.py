"""Transactional storage operations for Telegram delivery v1."""

from collections.abc import Mapping, Sequence
import datetime
import hashlib
import json
import sqlite3
from typing import Any
import uuid

from academix.db import models, normalize, queries


class TelegramIngestError(RuntimeError):
    """Reports a safe, machine-readable Telegram adapter error."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _require(condition: bool, code: str = "invalid_event") -> None:
    if not condition:
        raise TelegramIngestError(code)


def _integer(value: Any) -> bool:
    return type(value) is int and -(2**63) <= value < 2**63


def _utc(value: Any) -> datetime.datetime:
    try:
        moment = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        _require(moment.utcoffset() == datetime.timedelta(0))
        return moment
    except (AttributeError, TypeError, ValueError):
        raise TelegramIngestError("invalid_event") from None


def _uuid(value: Any) -> None:
    try:
        _require(isinstance(value, str) and str(uuid.UUID(value)) == value)
    except ValueError:
        raise TelegramIngestError("invalid_event") from None


def _json(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"),
                          ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError):
        raise TelegramIngestError("invalid_event") from None


def _identity(
    record: Mapping[str, Any], sequence_key: str
) -> tuple[str, str, int]:
    _require(isinstance(record, Mapping))
    version = record.get("schema_version")
    _require(type(version) is int and version == 1, "unsupported_schema")
    receiver = record.get("receiver_id")
    stream = record.get("stream_id")
    sequence = record.get(sequence_key)
    _require(isinstance(receiver, str) and bool(receiver.strip()))
    _uuid(stream)
    _require(_integer(sequence) and sequence > 0)
    return receiver, stream, sequence


def _stream(conn: sqlite3.Connection, receiver: str, stream: str,
            *, register: bool = False) -> None:
    row = conn.execute(
        "SELECT stream_id FROM telegram_streams WHERE receiver_id = ?",
        (receiver,),
    ).fetchone()
    if row is None and register:
        conn.execute("INSERT INTO telegram_streams VALUES (?, ?)",
                     (receiver, stream))
        conn.execute(
            "DELETE FROM telegram_health WHERE receiver_id=? "
            "AND json_extract(body, '$.stream_id') <> ?", (receiver, stream),
        )
    else:
        _require(row is not None and row["stream_id"] == stream,
                 "stream_conflict")


def switch_stream(conn: sqlite3.Connection, receiver: str,
                  old_stream: str, new_stream: str) -> None:
    """Switches receiver ownership after an explicit inbox replacement."""
    _uuid(new_stream)
    _stream(conn, receiver, old_stream)
    retired = conn.execute(
        "SELECT 1 FROM telegram_retired_streams WHERE receiver_id=? AND stream_id=?",
        (receiver, new_stream),
    ).fetchone()
    _require(old_stream != new_stream and retired is None, "stream_conflict")
    conn.execute("INSERT INTO telegram_retired_streams VALUES (?, ?)",
                 (receiver, old_stream))
    conn.execute("UPDATE telegram_streams SET stream_id=? WHERE receiver_id=?",
                 (new_stream, receiver))
    conn.execute(
        "UPDATE course_sources SET stream_id=?, title_seq=NULL, "
        "username_seq=NULL, activity_seq=NULL WHERE receiver_id=?",
        (new_stream, receiver),
    )
    conn.execute("DELETE FROM telegram_health WHERE receiver_id=?", (receiver,))


def _validate_patch(patch: Any, received: str) -> None:
    _require(isinstance(patch, dict) and _integer(patch.get("chat_id")))
    _require(set(patch) <= {
        "chat_id", "title", "public_username", "activity", "available_from_utc",
    } and len(patch) > 1)
    if "title" in patch:
        _require(isinstance(patch["title"], str) and bool(patch["title"].strip()))
    if "public_username" in patch:
        value = patch["public_username"]
        _require(value is None or (
            isinstance(value, str) and value.isascii()
            and value.replace("_", "").isalnum()
        ))
    activity = patch.get("activity")
    if "activity" in patch:
        _require(isinstance(activity, dict) and set(activity) == {
            "active", "evidence", "effective_at_utc",
        } and type(activity["active"]) is bool)
        if activity["evidence"] == "membership":
            _utc(activity["effective_at_utc"])
        else:
            _require(activity["evidence"] == "message" and activity["active"]
                     and activity["effective_at_utc"] is None)
    if patch.get("available_from_utc") is not None:
        _require(_utc(patch["available_from_utc"]) == _utc(received)
                 and activity is not None and activity["active"])


def _new_activity(state: dict, activity: dict, seq: int) -> bool:
    if activity["evidence"] == "message":
        return state["active"] is None
    current = state["activity_effective_at_utc"]
    if current is None:
        return True
    old_sequence = state["activity_seq"] or 0
    return (_utc(activity["effective_at_utc"]), seq) > (
        _utc(current), old_sequence,
    )


def _apply_patch(conn: sqlite3.Connection, patch: dict, receiver: str,
                 stream: str, seq: int, received: str) -> None:
    chat_id = patch["chat_id"]
    conn.execute(
        "INSERT INTO course_sources (chat_id) VALUES (?) "
        "ON CONFLICT (chat_id) DO NOTHING", (chat_id,),
    )
    state = dict(conn.execute(
        "SELECT * FROM course_sources WHERE chat_id=?", (chat_id,),
    ).fetchone())
    _require(state["receiver_id"] in (None, receiver), "stream_conflict")
    state.update(receiver_id=receiver, stream_id=stream)
    for field, version in (("title", "title_seq"),
                           ("public_username", "username_seq")):
        if field in patch and seq > (state[version] or 0):
            state[field] = patch[field]
            state[version] = seq

    activity = patch.get("activity")
    if activity is not None:
        if _new_activity(state, activity, seq):
            state.update(
                active=activity["active"],
                activity_evidence=activity["evidence"],
                activity_effective_at_utc=activity["effective_at_utc"],
                activity_seq=seq,
            )
        boundary = state["available_from_utc"]
        if activity["active"] and (boundary is None
                                   or _utc(received) < _utc(boundary)):
            state["available_from_utc"] = received

    conn.execute(
        """UPDATE course_sources SET receiver_id=:receiver_id,
        stream_id=:stream_id, title=:title, title_seq=:title_seq,
        active=:active, activity_evidence=:activity_evidence,
        activity_effective_at_utc=:activity_effective_at_utc,
        activity_seq=:activity_seq, available_from_utc=:available_from_utc,
        public_username=:public_username, username_seq=:username_seq
        WHERE chat_id=:chat_id""", state,
    )


def _validate_gap(gap: Any) -> None:
    _require(isinstance(gap, dict) and set(gap) == {
        "gap_id", "chat_id", "from_utc", "to_utc", "detected_at_utc",
        "reason", "certainty",
    })
    _uuid(gap["gap_id"])
    _require(gap["chat_id"] is None or _integer(gap["chat_id"]))
    start = _utc(gap["from_utc"])
    _require(gap["to_utc"] is None or _utc(gap["to_utc"]) > start)
    _utc(gap["detected_at_utc"])
    _require(gap["reason"] in ("receiver_outage", "bot_absent", "migration_unknown")
             and gap["certainty"] in ("possible", "confirmed"))


def _validate_event(event: Mapping[str, Any]) -> None:
    _require(set(event) == {
        "schema_version", "receiver_id", "stream_id", "event_seq",
        "telegram_update_id", "received_at_utc", "messages", "source_patch",
        "history_gaps",
    })
    update_id = event["telegram_update_id"]
    _require(update_id is None or _integer(update_id))
    received = event["received_at_utc"]
    _utc(received)
    patch = event["source_patch"]
    messages = event["messages"]
    gaps = event["history_gaps"]
    _require(isinstance(messages, list) and len(messages) <= 1
             and isinstance(gaps, list) and bool(messages or patch or gaps))
    chats = set()
    if patch is not None:
        _validate_patch(patch, received)
        chats.add(patch["chat_id"])
    for message in messages:
        _validate_message(message)
        chats.add(message["chat_id"])
    for gap in gaps:
        _validate_gap(gap)
        if gap["chat_id"] is not None:
            chats.add(gap["chat_id"])
        else:
            _require(update_id is None)
    if update_id is None:
        _require(not messages and patch is None)
    else:
        _require(len(chats) == 1)


def _validate_message(message: Any) -> None:
    _require(isinstance(message, dict) and set(message) == set(models.FIELDS))
    for field in ("chat_id", "message_id"):
        _require(_integer(message[field]))
    for field in ("chat_title", "text"):
        _require(isinstance(message[field], str))
    for field in ("author_id", "author_name", "attachment_name"):
        _require(message[field] is None or isinstance(message[field], str))
    reply = message["reply_to_message_id"]
    _require(reply is None or _integer(reply))
    _require(type(message["is_pinned"]) is bool)
    _utc(message["date"])
    if message["edit_date"] is not None:
        _utc(message["edit_date"])


def _save_message(conn: sqlite3.Connection, message: dict, received: str) -> str:
    row = normalize.normalize_message(message)
    assert row is not None  # The envelope has already been validated.
    row.update(date=message["date"], edit_date=message["edit_date"],
               inserted_at=received)
    if conn.execute(queries.INSERT_SQL, row).rowcount:
        return "inserted_messages"
    previous = conn.execute(
        "SELECT edit_date FROM messages WHERE chat_id=? AND message_id=?",
        (row["chat_id"], row["message_id"]),
    ).fetchone()["edit_date"]
    incoming = row["edit_date"]
    if previous is not None and (incoming is None
                                 or _utc(incoming) < _utc(previous)):
        return "stale_messages"
    conn.execute(queries.UPDATE_BY_KEY_SQL, row)
    return "updated_messages"


def apply_events(conn: sqlite3.Connection,
                 events: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Applies a batch on the caller's write transaction."""
    report = dict(accepted_event_ids=[], duplicate_event_ids=[],
                  inserted_messages=0, updated_messages=0, stale_messages=0)
    seen = set()
    for event in events:
        receiver, stream, seq = key = _identity(event, "event_seq")
        _stream(conn, receiver, stream, register=True)
        digest = hashlib.sha256(_json(event).encode("utf-8")).hexdigest()
        receipt = conn.execute(
            "SELECT digest FROM telegram_receipts "
            "WHERE receiver_id=? AND stream_id=? AND event_seq=?", key,
        ).fetchone()
        identity = dict(receiver_id=receiver, stream_id=stream, event_seq=seq)
        if receipt is not None:
            _require(receipt["digest"] == digest, "event_conflict")
            if key not in seen:
                report["duplicate_event_ids"].append(identity)
                seen.add(key)
            continue

        _validate_event(event)
        for message in event["messages"]:
            result = _save_message(conn, message, event["received_at_utc"])
            report[result] += 1
        patch = event["source_patch"]
        if patch is not None:
            _apply_patch(conn, patch, receiver, stream, seq,
                         event["received_at_utc"])
        for gap in event["history_gaps"]:
            conn.execute(
                """INSERT INTO telegram_gaps VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (receiver_id, gap_id) DO UPDATE SET
                    stream_id=excluded.stream_id, event_seq=excluded.event_seq,
                    body=excluded.body
                WHERE telegram_gaps.stream_id <> excluded.stream_id
                   OR telegram_gaps.event_seq < excluded.event_seq""",
                (receiver, gap["gap_id"], stream, seq, _json(gap)),
            )
        conn.execute("INSERT INTO telegram_receipts VALUES (?, ?, ?, ?)",
                     (*key, digest))
        report["accepted_event_ids"].append(identity)
        seen.add(key)
    return report


def _validate_queue(queue: dict) -> None:
    for field in ("pending_count", "quarantined_count"):
        count = queue[field]
        _require(count is None or (_integer(count) and count >= 0))
    oldest = queue["oldest_pending_received_at_utc"]
    if oldest is not None:
        _utc(oldest)
        _require(bool(queue["pending_count"]))


def save_snapshot(conn: sqlite3.Connection, snapshot: Mapping[str, Any]) -> None:
    """Replaces the health snapshot if its version is newer."""
    receiver, stream, seq = _identity(snapshot, "snapshot_seq")
    registered = conn.execute(
        "SELECT stream_id FROM telegram_streams WHERE receiver_id=?",
        (receiver,),
    ).fetchone()
    if registered is not None:
        _require(registered["stream_id"] == stream, "stream_conflict")
    queue_keys = {"pending_count", "quarantined_count",
                  "oldest_pending_received_at_utc"}
    _require(set(snapshot) == queue_keys | {
        "schema_version", "receiver_id", "stream_id", "snapshot_seq",
        "measured_at_utc", "last_poll_succeeded_at_utc",
        "last_transfer_succeeded_at_utc", "last_error_code", "error_since_utc",
        "sources",
    })
    _utc(snapshot["measured_at_utc"])
    for field in ("last_poll_succeeded_at_utc", "last_transfer_succeeded_at_utc",
                  "error_since_utc"):
        if snapshot[field] is not None:
            _utc(snapshot[field])
    code = snapshot["last_error_code"]
    _require(code is None or (isinstance(code, str) and code.isascii()
                              and code.replace("_", "").isalnum()))
    _validate_queue(snapshot)
    _require(isinstance(snapshot["sources"], list))
    chats = set()
    for queue in snapshot["sources"]:
        _require(isinstance(queue, dict) and set(queue) == queue_keys | {"chat_id"})
        chat_id = queue["chat_id"]
        _require(_integer(chat_id) and chat_id not in chats)
        chats.add(chat_id)
        _validate_queue(queue)

    body = _json(snapshot)
    row = conn.execute(
        "SELECT snapshot_seq, body FROM telegram_health WHERE receiver_id=?",
        (receiver,),
    ).fetchone()
    if row is not None and json.loads(row["body"])["stream_id"] != stream:
        _require(registered is None, "stream_conflict")
        conn.execute("DELETE FROM telegram_health WHERE receiver_id=?", (receiver,))
        row = None
    if row is not None and seq == row["snapshot_seq"]:
        _require(body == row["body"], "event_conflict")
        return
    conn.execute(
        """INSERT INTO telegram_health VALUES (?, ?, ?)
        ON CONFLICT (receiver_id) DO UPDATE SET
            snapshot_seq=excluded.snapshot_seq, body=excluded.body
        WHERE excluded.snapshot_seq > telegram_health.snapshot_seq""",
        (receiver, seq, body),
    )


def read_source(conn: sqlite3.Connection, chat_id: int) -> dict | None:
    """Reads one known source with nullable activity."""
    row = conn.execute(
        "SELECT * FROM course_sources WHERE chat_id=?", (chat_id,),
    ).fetchone()
    if row is None:
        chat = conn.execute(
            """SELECT (
                SELECT message.chat_title FROM messages AS message
                WHERE message.chat_id = ?
                  AND NULLIF(TRIM(message.chat_title), '') IS NOT NULL
                ORDER BY message.date DESC, message.message_id DESC LIMIT 1
            ) AS chat_title WHERE EXISTS (
                SELECT 1 FROM messages WHERE chat_id = ?
            )""", (chat_id, chat_id),
        ).fetchone()
        if chat is None:
            return None
        return dict(chat_id=chat_id, receiver_id=None, stream_id=None,
                    title=chat["chat_title"], title_seq=None, active=None,
                    activity_evidence="unknown", activity_effective_at_utc=None,
                    activity_seq=None, available_from_utc=None,
                    public_username=None, username_seq=None)
    source = dict(row)
    if source["active"] is not None:
        source["active"] = bool(source["active"])
    return source


def read_coverage(conn: sqlite3.Connection, chat_id: int,
                  from_utc: str, to_utc: str) -> dict[str, Any]:
    """Reads source evidence and the gaps intersecting the requested period."""
    start, end = _utc(from_utc), _utc(to_utc)
    _require(start < end)
    source = read_source(conn, chat_id)
    gaps = []
    snapshot = None
    if source is not None and source["receiver_id"] is not None:
        receiver = source["receiver_id"]
        for row in conn.execute(
            "SELECT body FROM telegram_gaps WHERE receiver_id=? ORDER BY gap_id",
            (receiver,),
        ):
            gap = json.loads(row["body"])
            if (gap["chat_id"] in (None, chat_id)
                and _utc(gap["from_utc"]) < end
                and (gap["to_utc"] is None or _utc(gap["to_utc"]) > start)):
                gaps.append(gap)
        row = conn.execute(
            "SELECT body FROM telegram_health WHERE receiver_id=?", (receiver,),
        ).fetchone()
        if row is not None:
            snapshot = json.loads(row["body"])
    return dict(schema_version=1, chat_id=chat_id,
                requested_from_utc=from_utc, requested_to_utc=to_utc,
                source=source, gaps=gaps, receiver_snapshot=snapshot)
