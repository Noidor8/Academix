"""Telegram-side client of D1's proposed atomic ingestion API."""

from collections.abc import Mapping
import copy
import datetime
import sqlite3
from typing import Any

from academix.telegram import inbox as telegram_inbox


class AdapterContractError(RuntimeError):
    """Indicates a missing adapter method or invalid receipt."""

    pass


def require_adapter(store: object) -> None:
    """Checks that the store implements the Telegram v1 write methods."""
    if not all(
        callable(getattr(store, name, None))
        for name in ("apply_telegram_events", "save_receiver_snapshot")
    ):
        raise AdapterContractError(
            "Telegram v1 requires apply_telegram_events and "
            "save_receiver_snapshot"
        )


def deliver_events(
    inbox: telegram_inbox.SqliteUpdateInbox,
    store: Any,
    *,
    now: str | None = None,
    batch_size: int = 100,
) -> int:
    """Delivers one pending batch and returns its acknowledged size."""
    require_adapter(store)
    events = inbox.journal.pending(batch_size, now=now or _now())
    if not events:
        return 0
    return _deliver_batch(inbox, store, events, now)


def _deliver_batch(
    inbox: telegram_inbox.SqliteUpdateInbox,
    store: Any,
    events: list[dict[str, Any]],
    now: str | None,
) -> int:
    try:
        report = store.apply_telegram_events(copy.deepcopy(events))
        _validate_receipts(events, report)
    except Exception as error:
        code = storage_error_code(error)
        if code != "invalid_event":
            inbox.journal.error(code, now or _now())
            if isinstance(error, sqlite3.Error):
                # An adapter may fail opening its DB before it can wrap SQLite.
                raise RuntimeError("Telegram storage is unavailable") from None
            raise
        # The adapter rolls an invalid batch back. Retry smaller batches in
        # order to isolate the offending event without dropping its neighbors.
        if len(events) == 1:
            inbox.journal.quarantine(
                events[0]["event_seq"], code, now or _now()
            )
            return 0
        middle = len(events) // 2
        return _deliver_batch(
            inbox, store, events[:middle], now
        ) + _deliver_batch(inbox, store, events[middle:], now)
    inbox.journal.acknowledge(events, now or _now())
    return len(events)


def storage_error_code(error: Exception) -> str:
    """Maps adapter failures to an allowlist of public diagnostic codes."""
    if isinstance(error, AdapterContractError):
        return "invalid_receipt"
    code = getattr(error, "code", None)
    if code in (
        "invalid_event", "unsupported_schema", "stream_conflict",
        "event_conflict",
    ):
        return code
    return "storage_unavailable"


def _now() -> str:
    return (
        datetime.datetime.now(datetime.timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def _validate_receipts(events, report):
    def identity(event):
        if not isinstance(event, Mapping):
            raise AdapterContractError("Invalid Telegram receipt")
        result = (
            event.get("receiver_id"),
            event.get("stream_id"),
            event.get("event_seq"),
        )
        if (
            not all(isinstance(v, str) and v for v in result[:2])
            or type(result[2]) is not int
        ):
            raise AdapterContractError("Invalid Telegram receipt")
        return result

    if not isinstance(report, Mapping):
        raise AdapterContractError("Invalid Telegram ingestion report")
    expected = {identity(event) for event in events}
    receipts = []
    for key in ("accepted_event_ids", "duplicate_event_ids"):
        values = report.get(key)
        if not isinstance(values, list):
            raise AdapterContractError("Invalid Telegram ingestion report")
        receipts.extend(identity(value) for value in values)
    if len(receipts) != len(set(receipts)) or set(receipts) != expected:
        raise AdapterContractError(
            "Telegram receipts do not cover the submitted batch"
        )


def publish_snapshot(
    inbox: telegram_inbox.SqliteUpdateInbox, store: Any, *, now: str
) -> dict[str, Any]:
    """Stores and returns the receiver snapshot measured at now."""
    require_adapter(store)
    snapshot = inbox.journal.snapshot(now)
    try:
        store.save_receiver_snapshot(snapshot)
    except sqlite3.Error:
        raise RuntimeError("Telegram storage is unavailable") from None
    return snapshot
