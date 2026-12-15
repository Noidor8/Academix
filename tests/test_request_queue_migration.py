"""Tests the Telegram queue cutover using the original SQLite schema."""

import asyncio
from contextlib import closing
import json
import sqlite3
import time
from unittest.mock import AsyncMock

import pytest
from aiogram import exceptions
from aiogram import methods

from academix.bot import request_queue
from academix.db import storage


def _create_legacy(path, rows):
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("""
            CREATE TABLE summary_requests (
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
        conn.execute("""
            CREATE UNIQUE INDEX summary_requests_active_user
            ON summary_requests (user_id) WHERE status IN ('queued', 'running')
        """)
        conn.executemany(
            "INSERT INTO summary_requests "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )


def test_cutover_preserves_pending_delivery_and_explicit_recovery(tmp_path):
    async def scenario():
        main = tmp_path / "academix.db"
        legacy = main.with_suffix(".requests.sqlite3")
        payload = {"selected": [-100123], "summary_type": "full"}
        parameters = json.dumps(payload)
        parts = [[None, "уже отправлено"], [None, "оставшаяся часть"]]
        retry_at = time.time() + 120
        _create_legacy(legacy, [
            ("partial", 1, 101, 11, parameters, "partial", "pending",
             json.dumps(parts), 1, retry_at),
            ("running", 2, 102, 12, parameters, "running", "waiting",
             None, 0, 0),
            ("waiting", 3, 103, 13, parameters, "queued", "waiting",
             None, 0, 0),
            ("failed", 4, 104, 14, parameters, "failed", "sent", None, 1, 0),
        ])
        original = legacy.read_bytes()
        await request_queue.RequestQueue(main).initialize()
        restored = request_queue.RequestQueue(main)
        await restored.initialize()
        assert await restored.active_status(3) == "queued"
        assert await restored.recovery_payload("running", 2) == payload
        assert await restored.recovery_payload("failed", 4) == payload
        assert await restored.recovery_payload("running", 3) is None

        bot = AsyncMock()
        generate = AsyncMock(return_value=("ready", [[None, "новая сводка"]]))
        assert await restored.process_next(bot, generate)
        generate.assert_not_awaited()
        assert bot.send_message.await_args.kwargs["chat_id"] == 102
        keyboard = bot.send_message.await_args.kwargs["reply_markup"]
        assert keyboard.inline_keyboard[0][0].callback_data == "u3:retry:running"

        with closing(sqlite3.connect(main)) as conn, conn:
            saved = conn.execute(
                """SELECT delivery_retry_at, next_chunk
                FROM summary_requests WHERE request_id = 'partial'""",
            ).fetchone()
            assert saved == (retry_at, 1)
            conn.execute(
                """UPDATE summary_requests SET delivery_retry_at = 0
                WHERE request_id = 'partial'""",
            )
        assert await restored.process_next(bot, generate)
        generate.assert_not_awaited()
        bot.send_message.assert_awaited_with(
            chat_id=101, text="оставшаяся часть",
        )
        assert await restored.process_next(bot, generate)
        generate.assert_awaited_once_with(bot, 3, payload)
        assert not await restored.process_next(bot, generate)
        assert legacy.read_bytes() == original

    asyncio.run(scenario())


def test_conflicting_import_rolls_back_rows_and_marker(tmp_path):
    main = tmp_path / "academix.db"
    legacy = main.with_suffix(".requests.sqlite3")
    store = storage.Storage(main).requests
    assert store.submit(
        "existing", 10, 10, 10, {}, deadline_at=time.time() + 120,
    ) == "accepted"
    _create_legacy(legacy, [
        ("other", 11, 11, 11, "{}", "queued", "waiting", None, 0, 0),
        ("existing", 12, 12, 12, "{}", "queued", "waiting", None, 0, 0),
    ])

    with pytest.raises(sqlite3.IntegrityError):
        store.import_legacy(legacy, lifetime_seconds=120, interrupted_text="x")
    assert store.get_status("other", 11) is None
    with closing(sqlite3.connect(legacy)) as conn, conn:
        conn.execute(
            "DELETE FROM summary_requests WHERE request_id = 'existing'",
        )
    assert store.import_legacy(
        legacy, lifetime_seconds=120, interrupted_text="x",
    ) == 1
    assert store.get_status("other", 11) == "queued"
    assert store.import_legacy(
        legacy, lifetime_seconds=120, interrupted_text="x",
    ) == 0


def test_database_failure_does_not_publish_acceptance(tmp_path, monkeypatch):
    async def scenario():
        queue = request_queue.RequestQueue(tmp_path / "academix.db")
        await queue.initialize()
        bot = AsyncMock()

        def fail(*args, **kwargs):
            raise sqlite3.OperationalError("disk unavailable")

        monkeypatch.setattr(queue._store, "submit", fail)
        with pytest.raises(sqlite3.OperationalError):
            await queue.submit(bot, "request", 1, 2, 3, {})
        bot.edit_message_text.assert_not_awaited()
        assert not queue.wake.is_set()

    asyncio.run(scenario())


def test_two_adapters_only_generate_and_send_once(tmp_path):
    async def scenario():
        main = tmp_path / "academix.db"
        first, second = (
            request_queue.RequestQueue(main), request_queue.RequestQueue(main)
        )
        await first.initialize()
        await second.initialize()
        bot = AsyncMock()
        generate = AsyncMock(return_value=("ready", [[None, "сводка"]]))
        assert await first.submit(bot, "request", 1, 2, 3, {})
        await asyncio.gather(
            first.process_next(bot, generate),
            second.process_next(bot, generate),
        )
        generate.assert_awaited_once_with(bot, 1, {})
        bot.send_message.assert_awaited_once_with(chat_id=2, text="сводка")

    asyncio.run(scenario())


def test_telegram_rate_limit_persists_retry_delay(tmp_path):
    async def scenario():
        path = tmp_path / "academix.db"
        queue = request_queue.RequestQueue(path)
        await queue.initialize()
        bot = AsyncMock()
        bot.send_message.side_effect = exceptions.TelegramRetryAfter(
            methods.SendMessage(chat_id=2, text="сводка"), "retry", 120,
        )
        generate = AsyncMock(return_value=("ready", [[None, "сводка"]]))
        assert await queue.submit(bot, "request", 1, 2, 3, {})
        before_send = time.time()
        assert await queue.process_next(bot, generate)
        with closing(sqlite3.connect(path)) as conn:
            status, retry_at, cursor = conn.execute(
                """SELECT delivery_status, delivery_retry_at, next_chunk
                FROM summary_requests""",
            ).fetchone()
        assert status == "pending"
        assert retry_at >= before_send + 120
        assert cursor == 0
        assert not await queue.process_next(bot, generate)
        generate.assert_awaited_once()

    asyncio.run(scenario())
