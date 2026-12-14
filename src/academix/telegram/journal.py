"""Durable Telegram-side delivery journal for the proposed D1 v1 adapter.

Only this module owns these tables, all in the inbox database. No main-DB SQL.
"""

from __future__ import annotations

import datetime
import json
import os
import sqlite3
from typing import Any
import uuid

from academix.telegram import normalize


def instant(value: str) -> datetime.datetime:
    """Parses a timestamp whose offset is UTC."""
    result = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None or result.utcoffset() != datetime.timedelta(0):
        raise ValueError("Timestamp must use UTC")
    return result


def text(value: datetime.datetime) -> str:
    """Formats a timestamp as a UTC string with a Z suffix."""
    return (
        value.astimezone(datetime.timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def encode(value: Any) -> str:
    """Serializes a value deterministically for journal storage."""
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )


class TelegramJournal:
    """Persists v1 delivery events and receiver state."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        self.db = connection

    def initialize(self) -> None:
        """Creates the journal and imports legacy inbox data if needed."""
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS telegram_delivery_identity (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                receiver_id TEXT NOT NULL, stream_id TEXT NOT NULL,
                snapshot_seq INTEGER NOT NULL DEFAULT 0,
                last_transfer_utc TEXT, last_error_code TEXT,
                error_since_utc TEXT
            );
            CREATE TABLE IF NOT EXISTS telegram_delivery_events (
                event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                update_id INTEGER UNIQUE
                    REFERENCES telegram_updates(update_id),
                chat_id INTEGER, received_at_utc TEXT NOT NULL,
                envelope_json TEXT, delivered_at_utc TEXT
            );
            CREATE TABLE IF NOT EXISTS telegram_source_state_v1 (
                chat_id INTEGER PRIMARY KEY, state_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS telegram_gap_state_v1 (
                gap_id TEXT PRIMARY KEY, chat_id INTEGER,
                reason TEXT NOT NULL, from_utc TEXT NOT NULL,
                gap_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS telegram_delivery_pending
                ON telegram_delivery_events(delivered_at_utc, event_seq);
        """)
        with self.db:
            exists = self.db.execute(
                "SELECT 1 FROM telegram_delivery_identity"
            ).fetchone()
            if exists:
                return
            receiver_id = os.getenv(
                "ACADEMIX_TELEGRAM_RECEIVER_ID", "telegram-main"
            )
            if not receiver_id.strip():
                raise ValueError("Telegram receiver ID must not be empty")
            self.db.execute(
                "INSERT INTO "
                "telegram_delivery_identity(singleton,receiver_id,stream_id) "
                "VALUES(1,?,?)",
                (receiver_id, str(uuid.uuid4())),
            )
            # Include already-processed membership events. Never reset legacy
            # ACKs.
            rows = self.db.execute(
                "SELECT update_id,payload_json,received_at_utc FROM "
                "telegram_updates ORDER BY received_at_utc,rowid"
            ).fetchall()
            if rows:
                start = min(instant(row[2]) for row in rows)
                end = datetime.datetime.now(datetime.timezone.utc)
                if end > start:
                    self._gap(
                        None,
                        text(start),
                        text(end),
                        text(end),
                        "migration_unknown",
                    )
                for update_id, payload, received in sorted(
                    rows, key=lambda row: instant(row[2])
                ):
                    self.capture(update_id, json.loads(payload), received)
            # Export legacy receiver gaps too; their loss certainty was unknown.
            for start, end, detected in self.db.execute(
                "SELECT from_utc,to_utc,detected_at_utc FROM "
                "telegram_history_gaps"
            ).fetchall():
                if instant(end) > instant(start):
                    self._gap(None, start, end, detected, "receiver_outage")

    def identity(self) -> dict[str, int | str]:
        """Reads the persisted receiver and stream identifiers."""
        receiver, stream = self.db.execute(
            "SELECT receiver_id,stream_id FROM telegram_delivery_identity "
            "WHERE singleton=1"
        ).fetchone()
        return {
            "schema_version": 1,
            "receiver_id": receiver,
            "stream_id": stream,
        }

    def capture(
        self, update_id: int, payload: dict[str, Any], received: str
    ) -> None:
        """Adds a received group update to the delivery journal."""
        event = (
            payload.get("my_chat_member")
            or payload.get("message")
            or payload.get("edited_message")
            or {}
        )
        chat = event.get("chat") or {}
        if chat.get("type") not in {"group", "supergroup"}:
            return
        self.db.execute(
            "INSERT OR IGNORE INTO "
            "telegram_delivery_events(update_id,chat_id,received_at_utc) "
            "VALUES(?,?,?)",
            (update_id, chat["id"], received),
        )

    def _envelope(self, seq, update_id, received, messages, patch, gaps):
        return dict(
            self.identity(),
            event_seq=seq,
            telegram_update_id=update_id,
            received_at_utc=received,
            messages=messages,
            source_patch=patch,
            history_gaps=gaps,
        )

    def _gap(self, chat_id, start, end, detected, reason):
        gap = dict(
            gap_id=str(uuid.uuid4()),
            chat_id=chat_id,
            from_utc=start,
            to_utc=end,
            detected_at_utc=detected,
            reason=reason,
            certainty="possible",
        )
        self._save_gap(gap)
        self._synthetic(gap, detected)
        return gap

    def _save_gap(self, gap):
        self.db.execute(
            "INSERT OR REPLACE INTO telegram_gap_state_v1 VALUES(?,?,?,?,?)",
            (
                gap["gap_id"],
                gap["chat_id"],
                gap["reason"],
                gap["from_utc"],
                encode(gap),
            ),
        )

    def _synthetic(self, gap, received):
        seq = self.db.execute(
            "INSERT INTO telegram_delivery_events(chat_id,received_at_utc) "
            "VALUES(?,?)",
            (gap["chat_id"], received),
        ).lastrowid
        envelope = self._envelope(seq, None, received, [], None, [gap])
        self.db.execute(
            "UPDATE telegram_delivery_events SET envelope_json=? WHERE "
            "event_seq=?",
            (encode(envelope), seq),
        )

    def observe_outage(self, last_poll: str | None, now: str) -> None:
        """Opens a possible gap after a long receiver outage."""
        if last_poll is None or instant(now) - instant(
            last_poll
        ) <= datetime.timedelta(hours=24):
            return
        row = self.db.execute(
            "SELECT gap_json FROM telegram_gap_state_v1 WHERE "
            "reason='receiver_outage' AND from_utc=?",
            (last_poll,),
        ).fetchone()
        if row is None:
            self._gap(None, last_poll, None, now, "receiver_outage")

    def poll_succeeded(self, last_poll: str | None, now: str) -> None:
        """Updates outage gaps after polling resumes."""
        self.observe_outage(last_poll, now)
        rows = self.db.execute(
            "SELECT gap_json FROM telegram_gap_state_v1 WHERE "
            "reason='receiver_outage'"
        ).fetchall()
        for (body,) in rows:
            gap = json.loads(body)
            if gap["to_utc"] is None and instant(now) > instant(
                gap["from_utc"]
            ):
                gap["to_utc"] = now
                self._save_gap(gap)
                self._synthetic(gap, now)

    def prepare(self, limit: int = 100) -> None:
        """Freezes event envelopes before the first delivery attempt."""
        with self.db:
            rows = self.db.execute(
                """SELECT e.event_seq,e.update_id,e.received_at_utc,
                       u.payload_json
                FROM telegram_delivery_events e
                JOIN telegram_updates u ON u.update_id=e.update_id
                WHERE e.envelope_json IS NULL ORDER BY e.event_seq LIMIT ?""",
                (limit,),
            ).fetchall()
            for seq, update_id, received, payload in rows:
                envelope = self._prepare_update(
                    seq, update_id, received, json.loads(payload)
                )
                self.db.execute(
                    "UPDATE telegram_delivery_events SET envelope_json=? "
                    "WHERE event_seq=?",
                    (encode(envelope), seq),
                )

    def _prepare_update(self, seq, update_id, received, payload):
        membership = payload.get("my_chat_member")
        event = (
            membership
            or payload.get("message")
            or payload.get("edited_message")
        )
        chat = event["chat"]
        chat_id = chat["id"]
        row = self.db.execute(
            "SELECT state_json FROM telegram_source_state_v1 WHERE chat_id=?",
            (chat_id,),
        ).fetchone()
        state = (
            json.loads(row[0])
            if row
            else dict(
                self.identity(),
                chat_id=chat_id,
                title=None,
                title_seq=None,
                active=None,
                activity_evidence="unknown",
                activity_effective_at_utc=None,
                activity_seq=None,
                available_from_utc=None,
                public_username=None,
                username_seq=None,
            )
        )
        patch = {"chat_id": chat_id}
        title = event.get("new_chat_title") or chat.get("title")
        if isinstance(title, str) and title.strip():
            patch["title"] = state["title"] = title
            state["title_seq"] = seq
        # Missing username is not evidence of removal.
        if "username" in chat:
            username = chat["username"]
            if username is None or (
                isinstance(username, str) and username.strip()
            ):
                patch["public_username"] = state["public_username"] = username
                state["username_seq"] = seq
        gaps = []
        if membership:
            member = membership["new_chat_member"]
            status = member["status"]
            if status not in {
                "creator",
                "administrator",
                "member",
                "restricted",
                "left",
                "kicked",
            }:
                raise ValueError("Invalid membership status")
            if (
                status == "restricted"
                and type(member.get("is_member")) is not bool
            ):
                raise ValueError("Invalid restricted membership")
            active = status in {"creator", "administrator", "member"} or (
                status == "restricted" and member["is_member"]
            )
            effective = text(
                datetime.datetime.fromtimestamp(
                    membership["date"], datetime.timezone.utc
                )
            )
            activity = dict(
                active=active, evidence="membership", effective_at_utc=effective
            )
            patch["activity"] = activity
            previous = state["activity_effective_at_utc"]
            if previous is None or instant(effective) >= instant(previous):
                open_gaps = [
                    json.loads(r[0])
                    for r in self.db.execute(
                        "SELECT gap_json FROM telegram_gap_state_v1 WHERE "
                        "chat_id=? AND reason='bot_absent'",
                        (chat_id,),
                    )
                ]
                open_gaps = [g for g in open_gaps if g["to_utc"] is None]
                if not active and not open_gaps:
                    gap = dict(
                        gap_id=str(uuid.uuid4()),
                        chat_id=chat_id,
                        from_utc=effective,
                        to_utc=None,
                        detected_at_utc=received,
                        reason="bot_absent",
                        certainty="possible",
                    )
                    self._save_gap(gap)
                    gaps.append(gap)
                elif active:
                    for gap in open_gaps:
                        # Telegram timestamps have one-second resolution. A
                        # later local event in that same second still closes
                        # the interval; retain a minimal possible gap.
                        end = max(
                            instant(effective),
                            instant(gap["from_utc"])
                            + datetime.timedelta(microseconds=1),
                        )
                        gap["to_utc"] = text(end)
                        self._save_gap(gap)
                        gaps.append(gap)
                state.update(
                    active=active,
                    activity_evidence="membership",
                    activity_effective_at_utc=effective,
                    activity_seq=seq,
                )
        else:
            active = True
            patch["activity"] = dict(
                active=True, evidence="message", effective_at_utc=None
            )
            if state["active"] is None:
                state.update(
                    active=True, activity_evidence="message", activity_seq=seq
                )
        if active:
            patch["available_from_utc"] = received
            if state["available_from_utc"] is None or instant(
                received
            ) < instant(state["available_from_utc"]):
                state["available_from_utc"] = received
        message = normalize.normalize_update(payload)
        if message is not None and message.chat_id != chat_id:
            raise ValueError("Message and source belong to different chats")
        self.db.execute(
            "INSERT OR REPLACE INTO telegram_source_state_v1 VALUES(?,?)",
            (chat_id, encode(state)),
        )
        return self._envelope(
            seq,
            update_id,
            received,
            [message.to_record()] if message else [],
            patch,
            gaps,
        )

    def pending(self, limit: int = 100) -> list[dict[str, Any]]:
        """Returns the next batch of undelivered event envelopes."""
        self.prepare(limit)
        rows = self.db.execute(
            "SELECT envelope_json FROM telegram_delivery_events WHERE "
            "delivered_at_utc IS NULL ORDER BY event_seq LIMIT ?",
            (limit,),
        ).fetchall()
        if any(row[0] is None for row in rows):
            raise RuntimeError("Telegram event is not prepared")
        return [json.loads(row[0]) for row in rows]

    def sources(self) -> list[dict[str, Any]]:
        """Reads the local source projections in chat order."""
        return [
            json.loads(row[0])
            for row in self.db.execute(
                "SELECT state_json FROM telegram_source_state_v1 ORDER BY "
                "chat_id"
            )
        ]

    def gaps(self) -> list[dict[str, Any]]:
        """Reads the local history gaps in chronological order."""
        return [
            json.loads(row[0])
            for row in self.db.execute(
                "SELECT gap_json FROM telegram_gap_state_v1 ORDER BY "
                "from_utc,gap_id"
            )
        ]

    def acknowledge(self, events: list[dict[str, Any]], now: str) -> None:
        """Marks receipts delivered and records the last transfer time."""
        if not events:
            return
        with self.db:
            for event in events:
                self.db.execute(
                    "UPDATE telegram_delivery_events SET delivered_at_utc=? "
                    "WHERE event_seq=?",
                    (now, event["event_seq"]),
                )
                if event["telegram_update_id"] is not None:
                    self.db.execute(
                        "UPDATE telegram_updates SET "
                        "processed_at_utc=?,processing_error=NULL WHERE "
                        "update_id=?",
                        (now, event["telegram_update_id"]),
                    )
            self.db.execute(
                "UPDATE telegram_delivery_identity SET "
                "last_transfer_utc=?,last_error_code=NULL,"
                "error_since_utc=NULL WHERE singleton=1",
                (now,),
            )

    def error(self, code: str, now: str) -> None:
        """Records a safe error code and the beginning of the error."""
        with self.db:
            self.db.execute(
                "UPDATE telegram_delivery_identity SET "
                "last_error_code=?,"
                "error_since_utc=COALESCE(error_since_utc,?) "
                "WHERE singleton=1",
                (code, now),
            )

    def snapshot(self, now: str) -> dict[str, Any]:
        # BEGIN IMMEDIATE keeps snapshot number and all queue reads consistent.
        """Measures receiver health and assigns a persistent sequence."""
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self.db.execute(
                "UPDATE telegram_delivery_identity SET "
                "snapshot_seq=snapshot_seq+1 WHERE singleton=1"
            )
            seq, transfer, error, since = self.db.execute(
                "SELECT "
                "snapshot_seq,last_transfer_utc,last_error_code,"
                "error_since_utc FROM telegram_delivery_identity"
            ).fetchone()
            poll = self.db.execute(
                "SELECT last_success_utc FROM telegram_receiver_state"
            ).fetchone()[0]
            count, oldest = 0, None
            by_chat = {}
            for chat_id, received in self.db.execute(
                "SELECT chat_id,received_at_utc FROM telegram_delivery_events "
                "WHERE delivered_at_utc IS NULL"
            ):
                count += 1
                if oldest is None or instant(received) < instant(oldest):
                    oldest = received
                n, first = by_chat.get(chat_id, (0, None))
                if first is None or instant(received) < instant(first):
                    first = received
                by_chat[chat_id] = (n + 1, first)
            sources = []
            for (chat_id,) in self.db.execute(
                "SELECT DISTINCT chat_id FROM telegram_delivery_events WHERE "
                "chat_id IS NOT NULL"
            ).fetchall():
                n, first = by_chat.get(chat_id, (0, None))
                sources.append(
                    dict(
                        chat_id=chat_id,
                        pending_count=n,
                        oldest_pending_received_at_utc=first,
                        quarantined_count=0,
                    )
                )
            result = dict(
                self.identity(),
                snapshot_seq=seq,
                measured_at_utc=now,
                last_poll_succeeded_at_utc=poll,
                last_transfer_succeeded_at_utc=transfer,
                pending_count=count,
                oldest_pending_received_at_utc=oldest,
                quarantined_count=0,
                last_error_code=error,
                error_since_utc=since,
                sources=sources,
            )
            self.db.commit()
            return result
        except BaseException:
            self.db.rollback()
            raise
