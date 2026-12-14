"""Telegram-side client of D1's proposed atomic ingestion API."""

from collections.abc import Mapping
import copy
import datetime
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
    try:
        events = inbox.journal.pending(batch_size)
    except Exception:
        inbox.journal.error("invalid_event", now or _now())
        raise
    if not events:
        return 0
    try:
        report = store.apply_telegram_events(copy.deepcopy(events))
        _validate_receipts(events, report)
    except Exception as error:
        code = (
            "invalid_receipt"
            if isinstance(error, AdapterContractError)
            else "storage_unavailable"
        )
        inbox.journal.error(code, now or _now())
        raise
    inbox.journal.acknowledge(events, now or _now())
    return len(events)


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
    store.save_receiver_snapshot(snapshot)
    return snapshot
