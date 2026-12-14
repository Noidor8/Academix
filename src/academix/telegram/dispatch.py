"""Delivers pending Telegram messages to the legacy store."""

from __future__ import annotations

import dataclasses
import datetime
import sqlite3
from typing import Mapping, Sequence

from academix.telegram import contracts
from academix.telegram import inbox as telegram_inbox
from academix.telegram import journal, normalize


def _utc_now() -> str:
    return (
        datetime.datetime.now(datetime.timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


@dataclasses.dataclass(frozen=True)
class DispatchReport:
    """Counts events read and normalized in one dispatch batch."""

    received: int
    normalized: int
    ignored: int
    saved: contracts.SaveReport


def dispatch_pending_updates(
    inbox: telegram_inbox.SqliteUpdateInbox,
    store: contracts.TelegramMessageStore,
    *,
    batch_size: int = 100,
) -> DispatchReport:
    """Saves a pending batch and marks its events processed."""
    updates = inbox.pending_updates(batch_size)
    now = _utc_now()
    normalized = {}
    ignored = []
    for update in updates:
        try:
            message = normalize.normalize_update(update.payload)
        except journal.INVALID_UPDATE_ERRORS:
            inbox.journal.quarantine_update(
                update.update_id, "invalid_update", now
            )
            continue
        if message is None:
            ignored.append(update.update_id)
        else:
            normalized[update.update_id] = message.to_record()
    records: Sequence[Mapping[str, object]] = list(normalized.values())
    try:
        saved = (
            store.save_messages(records)
            if records
            else contracts.SaveReport(0, 0, 0)
        )
    except sqlite3.Error:
        raise RuntimeError("Telegram storage is unavailable") from None
    accepted = list(normalized)
    if saved.skipped:
        rejected = getattr(saved, "skipped_messages", ())
        if len(rejected) != saved.skipped:
            # Without per-record evidence the legacy batch is safe to retry.
            raise RuntimeError(
                "Legacy adapter did not identify skipped records"
            )
        rejected_ids = [
            update_id for update_id, record in normalized.items()
            if record in rejected
        ]
        if len(rejected_ids) != saved.skipped:
            raise RuntimeError("Legacy adapter returned ambiguous skipped rows")
        for update_id in rejected_ids:
            inbox.journal.quarantine_update(update_id, "invalid_event", now)
            accepted.remove(update_id)
    inbox.mark_processed(
        ignored + accepted, _utc_now(), transferred=bool(accepted)
    )
    return DispatchReport(
        received=len(updates),
        normalized=len(normalized),
        ignored=len(ignored),
        saved=saved,
    )
