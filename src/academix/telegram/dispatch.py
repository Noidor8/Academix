"""Delivers pending Telegram messages to the legacy store."""

from __future__ import annotations

import dataclasses
import datetime
from typing import Mapping, Sequence

from academix.telegram import contracts
from academix.telegram import inbox as telegram_inbox
from academix.telegram import normalize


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
    normalized = [
        message
        for update in updates
        for message in [normalize.normalize_update(update.payload)]
        if message is not None
    ]
    records: Sequence[Mapping[str, object]] = [
        message.to_record() for message in normalized
    ]
    saved = (
        store.save_messages(records)
        if records
        else contracts.SaveReport(0, 0, 0)
    )
    inbox.mark_processed([update.update_id for update in updates], _utc_now())
    return DispatchReport(
        received=len(updates),
        normalized=len(normalized),
        ignored=len(updates) - len(normalized),
        saved=saved,
    )
