"""Tests course selection, summary delivery, and history warnings."""

import asyncio
from contextlib import closing
import json
import sqlite3
from datetime import datetime
from pathlib import Path
import sys
from unittest.mock import AsyncMock, Mock
from zoneinfo import ZoneInfo

import pytest
from aiogram import Bot, Dispatcher
from aiogram.methods import EditMessageText, SendMessage
from aiogram.types import Message, Update

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from academix import db
from academix.bot import handlers
from academix.bot import integration
from academix.bot.request_queue import RequestQueue
from academix.bot.validation import extract_period, parse_custom_period
from academix.db import telegram_ingest
from academix.telegram.access import AccessDecision
import academix_agent


def test_course_selection_checks_access_and_saves_preferences(monkeypatch, tmp_path):
    async def scenario():
        sent = []
        calls = []
        saved = {}
        denied = {-1003}
        catalog = [
            {"chat_id": -1001, "chat_title": "Алгебра", "active": True},
            {"chat_id": -1002, "chat_title": "История", "active": None},
            {"chat_id": -1003, "chat_title": "Закрытый курс", "active": True},
            {"chat_id": -1004, "chat_title": "Отключённый курс", "active": False},
        ]
        monkeypatch.setattr(db, "list_chats", lambda: catalog)
        monkeypatch.setattr(db, "get_source_coverage", lambda *_: {})
        monkeypatch.setattr(db, "get_user_preferences", saved.get)
        monkeypatch.setattr(db, "save_user_preferences", saved.__setitem__)

        async def check(self, chat_id, user_id):
            assert user_id == 42
            assert chat_id != -1004
            allowed = chat_id not in denied
            return AccessDecision(allowed, "member" if allowed else "membership_not_confirmed")

        async def summarize(request):
            calls.append(request["chat_id"])
            return {"homework": [{"title": "Упражнение"}], "overview": "Лишний раздел"}

        monkeypatch.setattr(handlers.AsyncTelegramAccessChecker, "check", check)
        monkeypatch.setattr(handlers, "create_summary", summarize)
        bot = Bot("123456:fake-token")
        dispatcher = Dispatcher()
        queue = RequestQueue(tmp_path / "queue.sqlite3")
        await queue.initialize()
        dispatcher.include_router(
            handlers.build_router({"timezone": ZoneInfo("Europe/Moscow")}, queue)
        )
        chat = {"id": 42, "type": "private"}
        user = {"id": 42, "first_name": "Тест", "is_bot": False}
        panel_id = 100
        sequence = 0

        async def respond(bot, method, **kwargs):
            nonlocal panel_id
            if isinstance(method, (SendMessage, EditMessageText)):
                sent.append(method)
                if isinstance(method, SendMessage):
                    panel_id += 1
                return Message(message_id=panel_id, date=1780000000, chat=chat, text=method.text)
            return True

        monkeypatch.setattr(bot.session, "make_request", AsyncMock(side_effect=respond))

        async def feed(**payload):
            nonlocal sequence
            sequence += 1
            update = Update.model_validate({"update_id": sequence, **payload})
            await dispatcher.feed_update(bot, update)

        async def say(text):
            await feed(message={"message_id": sequence, "date": 1780000000, "chat": chat, "from": user, "text": text})

        async def press(label):
            button = next(
                button for row in sent[-1].reply_markup.inline_keyboard for button in row
                if label in button.text
            )
            await feed(callback_query={
                "id": str(sequence), "from": user, "chat_instance": "private",
                "message": {"message_id": panel_id, "date": 1780000000, "chat": chat},
                "data": button.callback_data,
            })

        try:
            await say("/summary")
            assert "Закрытый курс" not in repr(sent[-1].reply_markup)
            assert "Отключённый курс" not in repr(sent[-1].reply_markup)
            await press("Алгебра")
            await press("История")
            await press("Готово")
            await press("Свой период")
            await say("2026-10-14 .. 2026-10-14")
            await press("Задания")
            assert not saved
            await press("Получить сводку")
            assert await queue.process_next(bot, handlers.generate_summary)
            assert sorted(calls) == ["-1001", "-1002"]
            assert saved[42] == db.UserPreferences((-1001, -1002), "assignments")
            assert "Упражнение" in sent[-1].text
            assert "Лишний раздел" not in sent[-1].text

            denied.add(-1002)
            await say("/summary")
            assert "✅ Алгебра" in repr(sent[-1].reply_markup)
            assert "История" not in repr(sent[-1].reply_markup)
            await press("Готово")
            await press("Сегодня")
            await press("Задания")
            denied.add(-1001)
            await press("Получить сводку")
            assert await queue.process_next(bot, handlers.generate_summary)
            assert "Доступ" in sent[-1].text
            assert sorted(calls) == ["-1001", "-1002"]
            # Recovery uses the confirmed settings and checks membership again.
            denied.remove(-1001)
            await press("Выбрать курсы")
            assert "✅ Алгебра" in repr(sent[-1].reply_markup)
            await press("Готово")
            await press("Вчера")
            await press("Задания")

            async def fail_with_context(request):
                raise handlers.SummaryError("context_too_large")

            monkeypatch.setattr(handlers, "create_summary", fail_with_context)
            await press("Получить сводку")
            assert await queue.process_next(bot, handlers.generate_summary)
            assert "слишком много сообщений" in sent[-1].text
            await press("Изменить период")
            await press("Сегодня")
            assert "✓ 📝 Задания" in repr(sent[-1].reply_markup)
        finally:
            await dispatcher.storage.close()
            await bot.session.close()

    asyncio.run(scenario())


def test_calendar_period_includes_last_day():
    zone = ZoneInfo("Europe/Moscow")
    chosen = parse_custom_period("2026-10-14 .. 2026-10-16", zone)
    assert chosen == {
        "period_start": "2026-10-14T00:00:00+03:00",
        "period_end": "2026-10-17T00:00:00+03:00",
    }
    week = extract_period("Последние 7 дней", zone, now=datetime(2026, 10, 16, 15, tzinfo=zone))
    assert week["period_start"] == "2026-10-10T00:00:00+03:00"
    assert week["period_end"] == chosen["period_end"]


def test_each_course_gets_its_own_attempt_budget(monkeypatch, tmp_path):
    from academix.bot import generation_config

    async def scenario():
        monkeypatch.setattr(db, "list_chats", lambda: [
            {"chat_id": -1001, "chat_title": "A", "active": True},
            {"chat_id": -1002, "chat_title": "B", "active": True},
            {"chat_id": -1003, "chat_title": "C", "active": True},
        ])
        monkeypatch.setattr(db, "save_user_preferences", lambda *_: None)
        monkeypatch.setattr(
            handlers.AsyncTelegramAccessChecker, "check",
            AsyncMock(return_value=AccessDecision(True, "member")),
        )
        seen = []
        both_started = asyncio.Event()

        async def render(chat_id, *args):
            seen.append(chat_id)
            if chat_id == -1001:
                return [[chat_id, "cached"]], None
            if chat_id == -1003:
                both_started.set()
            await both_started.wait()
            return [[chat_id, "summary"]], None

        monkeypatch.setattr(handlers, "_render_course", render)
        config = generation_config.GenerationConfig(
            attempt_seconds=0.25, queue_seconds=2, max_attempts=1,
        )
        queue = RequestQueue(tmp_path / "queue.db", config)
        await queue.initialize()
        queue.generation = object()
        bot = AsyncMock()
        data = {
            "selected": [-1001, -1002, -1003], "summary_type": "full",
            "period_start": "2026-10-14T00:00:00+00:00",
            "period_end": "2026-10-15T00:00:00+00:00", "user_request": "",
        }
        assert await queue.submit(bot, "two-courses", 1, 1, 1, data)
        assert await queue.process_next(bot, handlers.generate_summary)
        assert seen == [-1001, -1002, -1003]
        assert queue._store.get_status("two-courses", 1) == "ready"

    asyncio.run(scenario())


def test_queue_cancels_waiting_work_while_another_request_is_running(tmp_path):
    async def scenario():
        queue = RequestQueue(tmp_path / "queue.sqlite3")
        await queue.initialize()
        bot = AsyncMock()
        started = asyncio.Event()
        release = asyncio.Event()
        generated = []

        async def generate(bot, user_id, payload):
            generated.append(user_id)
            started.set()
            await release.wait()
            return "ready", [[None, "Сводка"]]

        assert await queue.submit(bot, "first", 1, 1, 1, {})
        assert not await queue.submit(bot, "duplicate", 1, 1, 1, {})
        first = asyncio.create_task(queue.process_next(bot, generate))
        await asyncio.wait_for(started.wait(), timeout=2)
        assert not await queue.cancel(bot, 1, "first")
        assert await queue.submit(bot, "second", 2, 2, 2, {})
        assert not await queue.cancel(bot, 1, "second")
        assert await queue.cancel(bot, 2, "second")
        assert not await queue.submit(bot, "second", 2, 2, 2, {})
        release.set()
        await first
        assert not await queue.process_next(bot, generate)
        assert generated == [1]

    asyncio.run(scenario())


@pytest.mark.parametrize("status", ["ready", "partial"])
def test_queue_resumes_delivery_after_restart_without_generating_again(
    tmp_path, status,
):
    from aiogram.exceptions import TelegramNetworkError

    async def scenario():
        path = tmp_path / "queue.sqlite3"
        queue = RequestQueue(path)
        await queue.initialize()
        bot = AsyncMock()
        bot.send_message.side_effect = [
            None, TelegramNetworkError(SendMessage(chat_id=1, text="часть 2"), "offline"),
        ]
        chunks = [[None, "часть 1"], [None, "часть 2"]]
        generate = AsyncMock(return_value=(status, chunks))
        await queue.submit(bot, "request", 1, 1, 1, {})
        assert await queue.process_next(bot, generate)
        with closing(sqlite3.connect(path)) as conn, conn:
            row = conn.execute(
                """SELECT status, delivery_status, next_chunk
                FROM summary_requests""",
            ).fetchone()
            assert row == (status, "pending", 1)
            conn.execute("UPDATE summary_requests SET delivery_retry_at = 0")
        restored = RequestQueue(path)
        await restored.initialize()
        bot.send_message.reset_mock(side_effect=True)
        assert await restored.process_next(bot, generate)
        generate.assert_awaited_once()
        bot.send_message.assert_awaited_once_with(chat_id=1, text="часть 2")
        with closing(sqlite3.connect(path)) as conn:
            delivery_status, result = conn.execute(
                "SELECT delivery_status, result FROM summary_requests",
            ).fetchone()
        assert delivery_status == "sent"
        assert json.loads(result) == chunks

    asyncio.run(scenario())


def test_summary_error_codes_and_safe_copy(monkeypatch):
    import sqlite3

    from academix.bot import service
    from academix.bot.errors import error_keyboard
    from academix_agent import AgentError

    async def scenario():
        request = {
            "chat_id": "-1001",
            "period_start": "2026-10-14T00:00:00+03:00",
            "period_end": "2026-10-15T00:00:00+03:00",
        }
        cases = [
            (TimeoutError("secret-detail"), "timeout", "Повторить"),
            (sqlite3.OperationalError("secret-detail"), "database", "Повторить"),
            (AgentError("secret-detail", code="unavailable"), "unavailable", "Повторить"),
            (AgentError("secret-detail", code="rate_limit"), "rate_limit", "Повторить"),
            (AgentError("secret-detail", code="invalid_response"), "invalid_response", "Повторить"),
            (AgentError("secret-detail", code="invalid_sources"), "invalid_sources", "Изменить период"),
            (AgentError("secret-detail", code="context_too_large"), "context_too_large", "Изменить период"),
        ]
        for error, code, button in cases:
            monkeypatch.setattr(service.integration, "call_agent", AsyncMock(side_effect=error))
            with pytest.raises(service.SummaryError) as caught:
                await service.create_summary(request)
            assert caught.value.code == code
            assert "secret-detail" not in str(caught.value)
            assert button in repr(error_keyboard(code, "request-id"))

    asyncio.run(scenario())


def test_summary_history_uses_requested_utc_period_and_selected_course(monkeypatch):
    from academix.bot.history import history_notes

    zone = ZoneInfo("Europe/Moscow")
    start = datetime.fromisoformat("2026-10-14T00:00:00+03:00")
    end = datetime.fromisoformat("2026-10-15T00:00:00+03:00")
    now = datetime.fromisoformat("2026-10-14T14:00:30+00:00")
    evidence = {
        "source": {"available_from_utc": "2026-10-13T23:00:00Z"},
        "gaps": [
            {
                "from_utc": "2026-10-13T20:55:00Z",
                "to_utc": "2026-10-13T21:16:00Z",
                "reason": "bot_absent",
                "certainty": "possible",
            },
            {
                "from_utc": "2026-10-14T13:55:00Z",
                "to_utc": None,
                "reason": "receiver_outage",
                "certainty": "possible",
            },
        ],
        "receiver_snapshot": {
            "measured_at_utc": "2026-10-14T14:00:00Z",
            "pending_count": 700,
            "sources": [
                {"chat_id": -1002, "pending_count": 700, "quarantined_count": 800},
                {"chat_id": -1001, "pending_count": 1, "quarantined_count": 2},
            ],
        },
    }

    def coverage(chat_id, from_utc, to_utc):
        assert (chat_id, from_utc, to_utc) == (
            -1001, "2026-10-13T21:00:00+00:00", "2026-10-14T21:00:00+00:00"
        )
        return evidence

    monkeypatch.setattr(db, "get_source_coverage", coverage)
    text = history_notes(-1001, start, end, zone, now=now)
    assert "Бот собирает сообщения с 14.10.2026 02:00" in text
    assert "С 14.10.2026 00:00:00 до 14.10.2026 00:16:00" in text
    assert "бот отсутствовал" in text and "сборщик сообщений был недоступен" in text
    assert "история может быть неполной" in text
    assert "конец пропуска неизвестен" in text
    assert "в очереди" in text and "из-за сбоя" in text
    assert "700" not in text and "800" not in text

    evidence["receiver_snapshot"]["measured_at_utc"] = "2026-10-14T13:55:00Z"
    stale = history_notes(-1001, start, end, zone, now=now)
    assert "Свежесть истории неизвестна" in stale
    assert "в очереди" not in stale


@pytest.mark.parametrize("coverage_unavailable", [False, True])
def test_summary_shares_utc_window_with_coverage_on_real_db(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    coverage_unavailable: bool,
) -> None:
    """Uses the requested UTC window and keeps history notes on empty results."""
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "main.db"))
    chat_id = -1001
    start = "2026-10-13T21:00:00.500000+00:00"
    end = "2026-10-13T21:00:01.500000+00:00"
    db.save_messages([
        {"chat_id": chat_id, "message_id": message_id, "date": date_value,
         "text": "Задание", "chat_title": "Алгебра"}
        for message_id, date_value in enumerate((
            "2026-10-13T21:00:00.499999Z", start, end,
        ), start=1)
    ])
    original = telegram_ingest.read_coverage

    def read(conn: sqlite3.Connection, chat: int, lower: str, upper: str):
        assert (chat, lower, upper) == (chat_id, start, end)
        if coverage_unavailable:
            raise sqlite3.OperationalError("internal coverage error")
        return original(conn, chat, lower, upper)

    read_coverage = Mock(side_effect=read)
    monkeypatch.setattr(telegram_ingest, "read_coverage", read_coverage)
    if coverage_unavailable:
        # An authorized course with no messages inside the window.
        db.save_messages([
            {"chat_id": chat_id, "message_id": 2, "date": end, "text": "Повтор"}
        ])
    client = Mock()
    client.complete.return_value = json.dumps({
        "overview": "Краткая сводка",
        "homework": [],
        "deadlines": [],
        "key_points": [],
        "uncertainties": [],
    })

    def run_agent(request: academix_agent.SummaryRequest) -> dict:
        result = academix_agent.Summarizer(client).summarize(request)
        return {**result.to_dict(), "has_messages": result.has_messages}

    monkeypatch.setattr(integration, "_summarize", run_agent)
    monkeypatch.setattr(
        handlers.AsyncTelegramAccessChecker, "check",
        AsyncMock(return_value=AccessDecision(True, "member")),
    )
    status, chunks = asyncio.run(handlers.generate_summary(Mock(), 42, {
        "selected": [chat_id],
        "summary_type": "full",
        "period_start": "2026-10-14T00:00:00.500000+03:00",
        "period_end": "2026-10-14T00:00:01.500000+03:00",
        "user_request": "",
    }))
    assert status == "ready"
    read_coverage.assert_called_once()
    ((source, text, code),) = chunks
    assert source == chat_id and code is None
    if coverage_unavailable:
        client.complete.assert_not_called()
        assert "За указанный период сообщений нет" in text
        assert "Не удалось проверить полноту и свежесть истории" in text
        assert "internal coverage error" not in text
    else:
        client.complete.assert_called_once()
        context = json.loads(client.complete.call_args.kwargs["user_prompt"])
        assert context["period"] == {"start": start, "end": end}
        assert [message["id"] for message in context["messages"]] == ["2"]
        assert "Неизвестно, с какого времени доступна история" in text
        assert "Свежесть истории неизвестна" in text


def test_summary_distinguishes_empty_from_failure_by_course(monkeypatch):
    from academix.bot.formatting import format_summary

    assert "https://t.me/c/1234567890/42" in format_summary(
        {"homework": [{"title": "Задание", "source_message_ids": ["42"]}]},
        chat_id=-1001234567890,
    )
    assert "Сообщение №42" in format_summary(
        {"homework": [{"title": "Задание", "source_message_ids": ["42"]}]}, chat_id=-400,
    )

    async def scenario():
        monkeypatch.setattr(db, "list_chats", lambda: [
            {"chat_id": -1001, "chat_title": "Алгебра", "active": True},
            {"chat_id": -1002, "chat_title": "История", "active": True},
        ])
        monkeypatch.setattr(db, "save_user_preferences", lambda *_: None)
        monkeypatch.setattr(db, "get_source_coverage", lambda *_: {
            "source": {"available_from_utc": "2026-10-14T00:00:00Z"},
        })
        monkeypatch.setattr(
            handlers.AsyncTelegramAccessChecker, "check",
            AsyncMock(return_value=AccessDecision(True, "member")),
        )
        monkeypatch.setattr(handlers, "create_summary", AsyncMock(side_effect=[
            {"has_messages": False, "cached_at_utc": "2026-10-14T12:00:00Z"},
            handlers.SummaryError("database"),
        ]))
        status, chunks = await handlers.generate_summary(AsyncMock(), 42, {
            "selected": [-1001, -1002],
            "summary_type": "assignments",
            "period_start": "2026-10-14T00:00:00+03:00",
            "period_end": "2026-10-15T00:00:00+03:00",
            "period_label": "Вчера",
            "user_request": "",
        })
        assert status == "partial"
        assert "Алгебра" in chunks[0][1] and "История" in chunks[1][1]
        assert "Сохранённая сводка от 14.10.2026 15:00" in chunks[0][1]
        assert "За указанный период сообщений нет" in chunks[0][1]
        assert "Бот собирает сообщения с" in chunks[0][1]
        assert "сообщений нет" not in chunks[1][1]
        assert chunks[1][2] == "database"

    asyncio.run(scenario())
