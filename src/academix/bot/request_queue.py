"""Adapts the main SQLite request queue to the Telegram summary UI."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
import logging
from pathlib import Path
import sqlite3
import time
from typing import Any, TypeAlias

import aiogram
from aiogram import exceptions
from aiogram import types

from academix.bot import errors
from academix.bot import integration
from academix.db import requests
from academix.db import storage
from academix.telegram import access


logger = logging.getLogger(__name__)
STATUSES = {
    "queued": "✅ Запрос принят. Ожидает обработки.",
    "running": "⏳ Запрос обрабатывается.",
    "ready": "✅ Сводка готова.",
    "partial": "⚠️ Готова часть сводок.",
    "failed": "⚠️ Ошибка. Сводку подготовить не удалось.",
    "cancelled": "Запрос отменён.",
}
DELIVERY_RETRY_SECONDS = 30


REQUEST_LIFETIME_SECONDS = 900
GENERATION_TIMEOUT_SECONDS = 300
GENERATION_LEASE_SECONDS = 360
DELIVERY_LEASE_SECONDS = 120
REQUEST_WORKERS = 4

_Chunks: TypeAlias = list[list[int | str | None]]
_Generate: TypeAlias = Callable[
    [aiogram.Bot, int, dict[str, Any]],
    Awaitable[tuple[requests.ResultStatus, _Chunks]],
]


class RequestQueue:
    """Publishes Telegram UI state and runs the existing summary worker."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.wake = asyncio.Event()
        self.publish_lock = asyncio.Lock()

    async def initialize(self) -> None:
        """Opens the main database and imports a stopped legacy queue."""
        self._store = await asyncio.to_thread(self._open_store)

    def _open_store(self) -> requests.RequestStore:
        store = storage.Storage(self.path).requests
        count = store.import_legacy(
            self.path.with_suffix(".requests.sqlite3"),
            lifetime_seconds=REQUEST_LIFETIME_SECONDS,
            interrupted_text=errors.error_text("interrupted"),
        )
        if count:
            logger.info("Перенесено запросов из старой очереди: %d", count)
        return store

    async def submit(
        self, bot: aiogram.Bot, request_id: str, user_id: int, chat_id: int,
        panel_id: int, payload: Mapping[str, Any],
    ) -> bool:
        """Accepts a request and publishes its cancel button after commit."""
        async with self.publish_lock:
            outcome = await asyncio.to_thread(
                self._store.submit, request_id, user_id, chat_id, panel_id,
                payload, deadline_at=time.time() + REQUEST_LIFETIME_SECONDS,
            )
            if outcome != "accepted":
                return False
            try:
                await self._panel(
                    bot, "queued", chat_id, panel_id, _cancel_keyboard(request_id)
                )
            finally:
                self.wake.set()
            return True

    async def active_status(self, user_id: int) -> str | None:
        """Reads the user's active request status."""
        return await asyncio.to_thread(self._store.active_status, user_id)

    async def recovery_payload(
        self, request_id: str, user_id: int,
    ) -> dict[str, Any] | None:
        """Reads the owner's parameters for an explicit new request."""
        return await asyncio.to_thread(
            self._store.recovery_payload, request_id, user_id,
        )

    async def cancel(
        self, bot: aiogram.Bot, user_id: int, request_id: str | None = None,
    ) -> bool:
        """Cancels only the owner's request before updating its panel."""
        async with self.publish_lock:
            row = await asyncio.to_thread(
                self._store.cancel, user_id, request_id,
            )
            if row is None:
                return False
            await self._show_status(bot, row)
            return True

    async def _panel(
        self, bot: aiogram.Bot, status: str, chat_id: int, panel_id: int,
        keyboard: types.InlineKeyboardMarkup | None = None,
    ) -> None:
        try:
            await bot.edit_message_text(
                text=STATUSES[status], chat_id=chat_id, message_id=panel_id,
                reply_markup=keyboard,
            )
        except exceptions.TelegramAPIError:
            logger.info("Не удалось обновить статус запроса в Telegram")

    async def _show_status(
        self, bot: aiogram.Bot, row: requests.RequestRow,
    ) -> None:
        keyboard = None
        if row["status"] == "running":
            keyboard = _cancel_keyboard(row["request_id"])
        await self._panel(
            bot, row["status"], row["delivery_chat_id"], row["panel_id"],
            keyboard,
        )

    async def process_next(self, bot: aiogram.Bot, generate: _Generate) -> bool:
        """Processes one due delivery or claims one generation attempt."""
        async with self.publish_lock:
            delivery = await self._claim_delivery()
            row = None
            if delivery is None:
                row = await asyncio.to_thread(
                    self._store.claim, lease_seconds=GENERATION_LEASE_SECONDS,
                )
        if row is not None:
            await self._generate(bot, generate, row)
        if delivery is None:
            # claim() can also publish timeout notices for expired requests.
            delivery = await self._claim_delivery()
        if delivery is not None:
            await self._show_status(bot, delivery)
            await self._deliver(bot, delivery)
        return row is not None or delivery is not None

    async def _generate(
        self, bot: aiogram.Bot, generate: _Generate, row: requests.RequestRow,
    ) -> None:
        await self._show_status(bot, row)
        remaining = row["lease_until"] - time.time()
        if remaining <= 0:
            return
        try:
            async with asyncio.timeout(
                min(GENERATION_TIMEOUT_SECONDS, remaining),
            ):
                with integration.use_queue_claim(
                    row["request_id"], row["claim_token"]
                ):
                    status, chunks = await generate(
                        bot, row["user_id"], row["payload"],
                    )
        except TimeoutError:
            status, chunks = "failed", _error_chunk("timeout")
        except sqlite3.Error:
            status, chunks = "failed", _error_chunk("database")
        except Exception:
            logger.warning("Ошибка подготовки сводки")
            status, chunks = "failed", _error_chunk("unknown")
        await asyncio.to_thread(
            self._store.complete, row["request_id"], row["claim_token"],
            status, chunks,
        )

    async def _claim_delivery(self) -> requests.RequestRow | None:
        return await asyncio.to_thread(
            self._store.claim_delivery, lease_seconds=DELIVERY_LEASE_SECONDS,
        )

    async def _deliver(
        self, bot: aiogram.Bot, row: requests.RequestRow,
    ) -> None:
        checker = access.AsyncTelegramAccessChecker(bot)
        request_id, token = row["request_id"], row["delivery_token"]
        chunks = row["result"]
        try:
            for index in range(row["next_chunk"], len(chunks)):
                chat_id, text, *codes = chunks[index]
                code = codes[0] if codes else None
                if chat_id is not None:
                    decision = await checker.check(chat_id, row["user_id"])
                    if decision.reason == "membership_check_failed":
                        await self._retry_delivery(row)
                        return
                    if not decision.allowed:
                        code = "access_changed"
                        text = errors.error_text(code)
                live = await asyncio.to_thread(
                    self._store.renew_delivery, request_id, token,
                    lease_seconds=DELIVERY_LEASE_SECONDS,
                )
                if not live:
                    return
                await self._send_chunk(bot, row, text, code)
                saved = await asyncio.to_thread(
                    self._store.record_chunk, request_id, token, index,
                )
                if not saved:
                    return
        except exceptions.TelegramRetryAfter as error:
            await self._retry_delivery(
                row, max(DELIVERY_RETRY_SECONDS, error.retry_after),
            )
            return
        except exceptions.TelegramAPIError:
            await self._retry_delivery(row)
            return
        await asyncio.to_thread(self._store.finish_delivery, request_id, token)

    async def _send_chunk(
        self, bot: aiogram.Bot, row: requests.RequestRow, text: str,
        code: str | None,
    ) -> None:
        options = {}
        if "https://t.me/c/" in text:
            options["link_preview_options"] = types.LinkPreviewOptions(
                is_disabled=True,
            )
        if code:
            request_id = None
            if row["status"] in {"failed", "partial"}:
                request_id = row["request_id"]
            options["reply_markup"] = errors.error_keyboard(code, request_id)
        await bot.send_message(
            chat_id=row["delivery_chat_id"], text=text, **options,
        )

    async def _retry_delivery(
        self, row: requests.RequestRow, delay: float = DELIVERY_RETRY_SECONDS,
    ) -> None:
        await asyncio.to_thread(
            self._store.finish_delivery, row["request_id"],
            row["delivery_token"], retry_at=time.time() + delay,
        )

    async def run(self, bot: aiogram.Bot, generate: _Generate) -> None:
        """Runs a bounded set of workers until the bot shuts down."""
        async with asyncio.TaskGroup() as workers:
            for _ in range(REQUEST_WORKERS):
                workers.create_task(self._run_worker(bot, generate))

    async def _run_worker(self, bot: aiogram.Bot, generate: _Generate) -> None:
        while True:
            self.wake.clear()
            try:
                if await self.process_next(bot, generate):
                    continue
            except sqlite3.Error:
                logger.warning("Хранилище очереди временно недоступно")
            try:
                await asyncio.wait_for(
                    self.wake.wait(), timeout=DELIVERY_RETRY_SECONDS,
                )
            except TimeoutError:
                pass


def _error_chunk(code: str) -> _Chunks:
    return [[None, errors.error_text(code), code]]


def _cancel_keyboard(request_id: str) -> types.InlineKeyboardMarkup:
    return types.InlineKeyboardMarkup(inline_keyboard=[[
        types.InlineKeyboardButton(
            text="Отменить запрос", callback_data=f"u2:{request_id}",
        ),
    ]])
