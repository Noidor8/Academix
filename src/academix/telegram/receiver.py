"""Receives Telegram updates and supervises message collection."""

from __future__ import annotations

import asyncio
import contextlib
import datetime
import importlib
import json
import logging
import os
import pathlib
import sqlite3
import sys
import threading
import time
from typing import Any, Optional
import urllib.error
import urllib.parse
import urllib.request

from academix.telegram import delivery, dispatch
from academix.telegram import inbox as telegram_inbox
from academix.telegram import worker as telegram_worker

LOGGER = logging.getLogger(__name__)
_ERROR_LOG_INTERVAL = 60.0
ALLOWED_UPDATES = [
    "message",
    "edited_message",
    "my_chat_member",
    "callback_query",
]


class TelegramApiError(RuntimeError):
    """A sanitized Bot API error that never contains the tokenized URL."""


class TelegramBotApi:
    """Makes synchronous requests to the Telegram Bot API."""

    def __init__(self, token: str) -> None:
        self._base_url = "https://api.telegram.org/bot{}".format(token)

    def get_updates(self, offset: int, timeout: int) -> list[dict[str, Any]]:
        """Fetches a batch of updates starting at the requested offset."""
        return self._call(
            "getUpdates",
            offset=offset,
            limit=100,
            timeout=timeout,
            allowed_updates=ALLOWED_UPDATES,
        )

    def get_chat_member(
        self,
        chat_id: int,
        user_id: int,
        *,
        request_timeout: float = 5.0,
    ) -> dict[str, Any]:
        """Fetches a user's current membership in a Telegram chat."""
        return self._call(
            "getChatMember",
            chat_id=chat_id,
            user_id=user_id,
            request_timeout=request_timeout,
        )

    def _call(
        self, method: str, *, request_timeout: float = 40, **params: Any
    ) -> Any:
        encoded = {
            key: json.dumps(value) if isinstance(value, (list, dict)) else value
            for key, value in params.items()
        }
        request = urllib.request.Request(
            "{}/{}".format(self._base_url, method),
            data=urllib.parse.urlencode(encoded).encode("utf-8"),
            method="POST",
        )
        try:
            with urllib.request.urlopen(
                request, timeout=request_timeout
            ) as response:
                payload = json.load(response)
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
            raise TelegramApiError(
                f"Telegram call {method!r} failed; "
                "check the token and network."
            ) from None
        if not payload.get("ok"):
            raise TelegramApiError(
                "Telegram call {!r} failed: {}".format(
                    method, payload.get("description", "unknown Telegram error")
                )
            )
        return payload.get("result")


def utc_now() -> datetime.datetime:
    """Returns the current time as an aware UTC datetime."""
    return datetime.datetime.now(datetime.timezone.utc)


def utc_text(value: datetime.datetime) -> str:
    """Formats a datetime as a UTC string with a Z suffix."""
    return (
        value.astimezone(datetime.timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def update_kind(update: dict[str, Any]) -> str:
    """Returns the supported update type or the unknown marker."""
    for kind in ALLOWED_UPDATES:
        if kind in update:
            return kind
    return "other"


class TelegramLongPollingReceiver:
    """Receives Telegram updates using its own inbox checkpoint."""

    def __init__(
        self,
        bot: TelegramBotApi,
        inbox: telegram_inbox.SqliteUpdateInbox,
        *,
        polling_timeout: int = 25,
    ) -> None:
        self._bot = bot
        self._inbox = inbox
        self._polling_timeout = polling_timeout

    def run(self, *, stop_event: Optional[threading.Event] = None) -> None:
        state = self._inbox.get_state()
        next_offset = state.next_offset
        self._record_startup_gap(state.last_success_utc)
        backoff_seconds = 1.0
        LOGGER.info("Telegram receiver started at offset %s", next_offset)

        while stop_event is None or not stop_event.is_set():
            try:
                updates = self._bot.get_updates(
                    next_offset, self._polling_timeout
                )
                received_at = utc_text(utc_now())
                raw_updates = [
                    telegram_inbox.RawTelegramUpdate(
                        update_id=int(update["update_id"]),
                        kind=update_kind(update),
                        payload=update,
                        received_at_utc=received_at,
                    )
                    for update in updates
                ]
                stored_offset = (
                    max(int(update["update_id"]) for update in updates) + 1
                    if updates
                    else next_offset
                )
                self._inbox.store_poll(
                    raw_updates,
                    next_offset=stored_offset,
                    succeeded_at_utc=received_at,
                )
                # Acknowledge updates to Telegram only after the inbox commits.
                next_offset = stored_offset
                if updates:
                    LOGGER.info(
                        "Stored %s update(s); next offset is %s",
                        len(updates),
                        next_offset,
                    )
                backoff_seconds = 1.0
            except KeyboardInterrupt:
                raise
            except Exception:
                LOGGER.error(
                    "Telegram receiver failed; retrying in %.1f seconds",
                    backoff_seconds,
                )
                if stop_event is None:
                    time.sleep(backoff_seconds)
                else:
                    stop_event.wait(backoff_seconds)
                backoff_seconds = min(backoff_seconds * 2, 30.0)

    def _record_startup_gap(self, last_success_utc: Optional[str]) -> None:
        if last_success_utc is None:
            return
        previous = datetime.datetime.fromisoformat(
            last_success_utc.replace("Z", "+00:00")
        )
        current = utc_now()
        if current - previous <= datetime.timedelta(hours=24):
            return
        self._inbox.record_gap(
            from_utc=utc_text(previous),
            to_utc=utc_text(current),
            detected_at_utc=utc_text(current),
            reason=(
                "receiver was offline longer than Telegram's update retention "
                "window"
            ),
        )
        LOGGER.warning("Recorded a possible history gap after a >24h outage")


def _database():
    source = os.getenv("ACADEMIX_DB_SOURCE")
    if source and source not in sys.path:
        sys.path.insert(0, source)
    return importlib.import_module(
        os.getenv("ACADEMIX_DB_MODULE", "academix.db")
    )


def _inbox(path):
    inbox = telegram_inbox.SqliteUpdateInbox(path)
    try:
        inbox.open(rebuild_source_catalog=False)
    except BaseException:
        inbox.close()
        raise
    return inbox


def _store_poll(path, updates, next_offset, report_backlog=False):
    with contextlib.closing(_inbox(path)) as inbox:
        if next_offset is None:
            next_offset = inbox.get_state().next_offset
        now = utc_text(utc_now())
        inbox.store_poll(updates, next_offset=next_offset, succeeded_at_utc=now)
        if report_backlog:
            with contextlib.suppress(sqlite3.Error, ValueError):
                health = inbox.journal.health(
                    now, legacy=_delivery_mode() == "legacy"
                )
                return health["pending_count"]
        return None


class _FailureLog:
    """Limits repeated failure logs and announces successful recovery."""

    def __init__(self) -> None:
        self.code: str | None = None
        self.since: str | None = None
        self.last_log = 0.0

    def failed(self, code: str, since: str | None = None) -> None:
        now = time.monotonic()
        if code != self.code or now - self.last_log >= _ERROR_LOG_INTERVAL:
            LOGGER.warning("Telegram failure: %s", code)
            self.last_log = now
        if code != self.code:
            self.since = since
        self.code = code

    def recovered(self, pending_count: int | None) -> None:
        if self.code is not None:
            LOGGER.warning(
                "Telegram recovered: %s; pending=%s", self.code, pending_count
            )
            self.code = None
            self.since = None


def _collect(path, stop):
    with contextlib.closing(_inbox(path)) as inbox:
        mode = _delivery_mode()
        store = _database()
        if mode == "v1":
            delivery.require_adapter(store)
        next_snapshot = 0.0
        failure = _FailureLog()
        while not stop.is_set():
            now = utc_text(utc_now())
            stage = "inbox"
            try:
                inbox.observe_outage(now)
                stage = "delivery"
                if mode == "v1":
                    delivery.deliver_events(inbox, store)
                else:
                    dispatch.dispatch_pending_updates(inbox, store)
                if mode == "v1" and time.monotonic() >= next_snapshot:
                    stage = "snapshot"
                    delivery.publish_snapshot(
                        inbox, store, now=utc_text(utc_now())
                    )
                    next_snapshot = time.monotonic() + 5
                inbox.journal.clear_error()
                if failure.code is not None:
                    health = inbox.journal.health(now, legacy=mode == "legacy")
                    failure.recovered(health["pending_count"])
            except Exception as error:
                code = (
                    "inbox_unavailable"
                    if stage == "inbox" or isinstance(error, sqlite3.Error)
                    else delivery.storage_error_code(error)
                )
                failure.failed(code, now)
                with contextlib.suppress(sqlite3.Error):
                    inbox.journal.error(code, failure.since or now)
            stop.wait(0.5)


def _delivery_mode() -> str:
    mode = os.getenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "v1")
    if mode not in {"legacy", "v1"}:
        raise ValueError("Telegram delivery mode must be legacy or v1")
    return mode


async def run(bot, dispatcher):
    """Persists group batches before aiogram advances the polling offset.

    The inbox next_offset is a local capture checkpoint, not aiogram's restart
    cursor or evidence of server acknowledgement. On restart, unconfirmed
    updates may replay; the inbox deduplicates them by update_id.
    """
    from aiogram import methods
    from aiogram.client import default

    def serialize_unknown(value: Any) -> None:
        # Link preview options may contain aiogram's unset-value sentinel.
        if isinstance(value, default.Default):
            return None
        raise TypeError("Unsupported Telegram update value")

    path = telegram_inbox.default_path()
    if _delivery_mode() == "v1":
        delivery.require_adapter(_database())
    try:
        webhook = await bot.get_webhook_info()
    except Exception:
        raise TelegramApiError("Telegram webhook check failed") from None
    if webhook.url:
        raise ValueError("Для polling нужно отключить webhook")

    poll_failure = _FailureLog()

    def record_poll_failure(code):
        with contextlib.suppress(OSError, sqlite3.Error):
            with contextlib.closing(_inbox(path)) as inbox:
                inbox.journal.poll_error(code, utc_text(utc_now()))

    async def capture(make_request, client, method):
        if not isinstance(method, methods.GetUpdates):
            return await make_request(client, method)
        try:
            result = await make_request(client, method)
        except Exception:
            poll_failure.failed("telegram_unavailable")
            await asyncio.to_thread(record_poll_failure, "telegram_unavailable")
            raise TelegramApiError("Telegram polling failed") from None
        try:
            received_at = utc_text(utc_now())
            groups = []
            for update in result:
                payload = update.model_dump(
                    mode="json",
                    by_alias=True,
                    exclude_none=True,
                    fallback=serialize_unknown,
                )
                if telegram_inbox.is_group_update(payload):
                    groups.append(
                        telegram_inbox.RawTelegramUpdate(
                            update.update_id,
                            update_kind(payload),
                            payload,
                            received_at,
                        )
                    )
            next_offset = (
                max(u.update_id for u in result) + 1 if result else None
            )
            pending = await asyncio.to_thread(
                _store_poll, path, groups, next_offset,
                poll_failure.code is not None,
            )
        except Exception:
            poll_failure.failed("inbox_unavailable")
            await asyncio.to_thread(record_poll_failure, "inbox_unavailable")
            raise TelegramApiError("Telegram inbox capture failed") from None
        poll_failure.recovered(pending)
        return result

    with contextlib.closing(telegram_inbox.SqliteUpdateInbox(path)) as inbox:
        inbox.open()
    dispatcher.message.filter(lambda message: message.chat.type == "private")
    worker = telegram_worker.CollectorProcess(
        path, float(os.getenv("ACADEMIX_TELEGRAM_COLLECTOR_STOP_TIMEOUT", "5"))
    )
    worker.start()
    bot.session.middleware.register(capture)
    collector = asyncio.create_task(worker.wait())
    polling = asyncio.create_task(
        dispatcher.start_polling(
            bot,
            allowed_updates=ALLOWED_UPDATES,
            close_bot_session=False,
        )
    )
    try:
        done, _ = await asyncio.wait(
            {polling, collector}, return_when=asyncio.FIRST_COMPLETED
        )
        if collector in done:
            await collector
        await polling
    finally:
        try:
            if not polling.done():
                # Let aiogram stop its own polling tasks and run shutdown hooks.
                await dispatcher.stop_polling()
        finally:
            try:
                await worker.stop()
            finally:
                try:
                    await asyncio.gather(
                        polling, collector, return_exceptions=True
                    )
                finally:
                    try:
                        worker.close()
                    finally:
                        bot.session.middleware.unregister(capture)
    # Also surface a collector failure that coincided with normal shutdown.
    await collector
