"""Persistent request and delivery state for the bot's single background worker."""

import asyncio
import json
import logging
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from aiogram.exceptions import TelegramAPIError, TelegramRetryAfter
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions

from academix.telegram.access import AsyncTelegramAccessChecker

from .errors import error_keyboard, error_text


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


class RequestQueue:
    def __init__(self, path: Path):
        self.path = path
        self.wake = asyncio.Event()
        self.publish_lock = asyncio.Lock()

    def _query(self, sql, params=()):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.row_factory = sqlite3.Row
            return conn.execute(sql, params).fetchone()

    async def initialize(self):
        await asyncio.to_thread(self.path.parent.mkdir, parents=True, exist_ok=True)
        await asyncio.to_thread(self._query, """
            CREATE TABLE IF NOT EXISTS summary_requests (
                request_id TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                panel_id INTEGER NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                delivery_status TEXT NOT NULL DEFAULT 'waiting',
                result TEXT,
                next_chunk INTEGER NOT NULL DEFAULT 0,
                retry_at REAL NOT NULL DEFAULT 0
            )
        """)
        await asyncio.to_thread(self._query, """
            CREATE UNIQUE INDEX IF NOT EXISTS summary_requests_active_user
            ON summary_requests (user_id) WHERE status IN ('queued', 'running')
        """)

    async def recover(self):
        # The old process may already have called the provider. Ask for a new
        # request instead of silently charging for the interrupted work twice.
        await self._fail_running("interrupted")

    async def _fail_running(self, code):
        result = json.dumps([[None, error_text(code), code]])
        await asyncio.to_thread(self._query, """
            UPDATE summary_requests SET status = 'failed',
                delivery_status = 'pending', result = ? WHERE status = 'running'
        """, (result,))

    async def submit(self, bot, request_id, user_id, chat_id, panel_id, payload):
        async with self.publish_lock:
            row = await asyncio.to_thread(self._query, """
                INSERT INTO summary_requests
                    (request_id, user_id, chat_id, panel_id, payload, status)
                VALUES (?, ?, ?, ?, ?, 'queued')
                ON CONFLICT DO NOTHING RETURNING *
            """, (request_id, user_id, chat_id, panel_id, json.dumps(payload)))
            if row is None:
                return False
            try:
                keyboard = InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="Отменить запрос", callback_data=f"u2:{request_id}")
                ]])
                await self._panel(bot, row, reply_markup=keyboard)
            finally:
                self.wake.set()
            return True

    async def active_status(self, user_id):
        row = await asyncio.to_thread(self._query, """
            SELECT status FROM summary_requests
            WHERE user_id = ? AND status IN ('queued', 'running')
        """, (user_id,))
        return row["status"] if row else None

    async def recovery_payload(self, request_id, user_id):
        row = await asyncio.to_thread(self._query, """
            SELECT payload FROM summary_requests
            WHERE request_id = ? AND user_id = ? AND status IN ('failed', 'partial')
        """, (request_id, user_id))
        return json.loads(row["payload"]) if row else None

    async def cancel(self, bot, user_id, request_id=None):
        async with self.publish_lock:
            row = await asyncio.to_thread(self._query, """
                UPDATE summary_requests SET status = 'cancelled',
                    delivery_status = 'skipped', payload = '{}'
                WHERE user_id = ? AND status = 'queued'
                    AND (? IS NULL OR request_id = ?)
                RETURNING *
            """, (user_id, request_id, request_id))
            if row:
                await self._panel(bot, row)
            return row is not None

    async def _panel(self, bot, row, **kwargs):
        try:
            await bot.edit_message_text(
                text=STATUSES[row["status"]], chat_id=row["chat_id"],
                message_id=row["panel_id"], **kwargs,
            )
        except TelegramAPIError:
            logger.info("Не удалось обновить статус запроса в Telegram")

    async def process_next(self, bot, generate):
        async with self.publish_lock:
            row = await asyncio.to_thread(self._query, """
                SELECT * FROM summary_requests
                WHERE delivery_status = 'pending' AND retry_at <= ?
                ORDER BY rowid LIMIT 1
            """, (time.time(),))
            if row is None:
                row = await asyncio.to_thread(self._query, """
                    UPDATE summary_requests SET status = 'running'
                    WHERE rowid = (
                        SELECT rowid FROM summary_requests
                        WHERE status = 'queued' ORDER BY rowid LIMIT 1
                    )
                    RETURNING *
                """)
        if row is None:
            return False
        if row["status"] == "running":
            await self._panel(bot, row)
            try:
                status, chunks = await generate(bot, row["user_id"], json.loads(row["payload"]))
            except sqlite3.Error:
                status, chunks = "failed", [[None, error_text("database"), "database"]]
            except Exception:
                logger.warning("Ошибка подготовки сводки")
                status, chunks = "failed", [[None, error_text("unknown"), "unknown"]]
            row = await asyncio.to_thread(self._query, """
                UPDATE summary_requests SET status = ?, result = ?,
                    payload = CASE WHEN ? = 'ready' THEN '{}' ELSE payload END,
                    delivery_status = 'pending'
                WHERE request_id = ? RETURNING *
            """, (status, json.dumps(chunks), status, row["request_id"]))
        await self._panel(bot, row)
        await self._deliver(bot, row)
        return True

    async def _deliver(self, bot, row):
        checker = AsyncTelegramAccessChecker(bot)
        chunks = json.loads(row["result"])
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
                        text = error_text(code)
                options = {}
                if "https://t.me/c/" in text:
                    options["link_preview_options"] = LinkPreviewOptions(is_disabled=True)
                if code:
                    request_id = row["request_id"] if row["status"] in {"failed", "partial"} else None
                    options["reply_markup"] = error_keyboard(code, request_id)
                await bot.send_message(chat_id=row["chat_id"], text=text, **options)
                await asyncio.to_thread(self._query, """
                    UPDATE summary_requests SET next_chunk = ?
                    WHERE request_id = ?
                """, (index + 1, row["request_id"]))
        except TelegramRetryAfter as error:
            await self._retry_delivery(row, max(DELIVERY_RETRY_SECONDS, error.retry_after))
            return
        except TelegramAPIError:
            await self._retry_delivery(row)
            return
        await asyncio.to_thread(self._query, """
            UPDATE summary_requests SET delivery_status = 'sent', result = NULL
            WHERE request_id = ?
        """, (row["request_id"],))

    async def _retry_delivery(self, row, delay=DELIVERY_RETRY_SECONDS):
        await asyncio.to_thread(self._query, """
            UPDATE summary_requests SET retry_at = ? WHERE request_id = ?
        """, (time.time() + delay, row["request_id"]))

    async def run(self, bot, generate):
        database_failed = False
        while True:
            self.wake.clear()
            try:
                if database_failed:
                    await self._fail_running("database")
                    database_failed = False
                if await self.process_next(bot, generate):
                    continue
            except sqlite3.Error:
                logger.warning("Хранилище очереди временно недоступно")
                database_failed = True
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=DELIVERY_RETRY_SECONDS)
            except TimeoutError:
                pass
