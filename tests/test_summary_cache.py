"""Tests summary caching, shared generation, and Telegram delivery."""

import asyncio
from configparser import ConfigParser
from dataclasses import replace
from datetime import datetime, timedelta
import io
import json
from pathlib import Path
import sys
import threading
import time
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest
from aiogram import exceptions
from aiogram import methods

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from academix.bot import handlers
from academix.bot import integration
from academix.bot import request_queue
from academix.db import storage
from academix.telegram import access
from academix_agent import agent
from tests.test_storage import make_message
from tests.test_telegram_ingest import event


_REQUEST = agent.SummaryRequest(
    "-1001", "2026-10-14T00:00:00Z", "2026-10-15T00:00:00Z",
)


@pytest.fixture
def provider(monkeypatch):
    """Returns the requests seen by an in-process OpenRouter substitute."""
    requests = []

    def respond(request, *, timeout):
        payload = json.loads(request.data)
        requests.append(payload)
        context = json.loads(payload["messages"][1]["content"])
        summary = {
            "overview": context["messages"][-1]["text"],
            "homework": [],
            "deadlines": [],
            "key_points": [],
            "uncertainties": [],
        }
        response = {
            "model": payload["model"],
            "choices": [{
                "message": {"content": json.dumps(summary)},
                "finish_reason": "stop",
            }],
        }
        return io.BytesIO(json.dumps(response).encode())

    monkeypatch.setattr(agent, "urlopen", respond)
    return respond, requests


def _generate(store, request=_REQUEST, *, model="model-a", prompt="prompt-a"):
    return agent.summarize_cached(
        request, agent.OpenRouterClient("test-key", model), store,
        system_prompt=prompt,
    )


def test_cache_persists_and_keys_by_effective_request(tmp_path, provider):
    _, calls = provider
    store = storage.Storage(tmp_path / "main.db")
    store.save_messages([make_message()])
    first = _generate(store)
    assert "cached_at_utc" not in first
    same_period = replace(
        _REQUEST, period_start="2026-10-14T03:00:00+03:00"
    )
    hit = _generate(storage.Storage(store.path), same_period)
    hit_at = hit.pop("cached_at_utc")
    assert datetime.fromisoformat(hit_at).utcoffset() == timedelta(0)
    assert hit == first
    assert _generate(store)["cached_at_utc"] == hit_at
    assert len(calls) == 1

    _generate(store, model="model-b")
    _generate(store, prompt="prompt-b")
    _generate(store, replace(_REQUEST, summary_type="deadlines"))
    _generate(store, replace(_REQUEST, user_request="Сроки"))
    assert len(calls) == 5


def test_cache_revision_follows_both_message_writers(tmp_path, provider):
    _, calls = provider
    store = storage.Storage(tmp_path / "main.db")
    original = make_message(is_pinned=False)
    store.save_messages([original])
    _generate(store)
    store.save_messages([original, make_message(chat_id=-1002)])
    assert "cached_at_utc" in _generate(store)

    edited = dict(
        original, text="До понедельника", edit_date="2026-10-14T14:00:00Z"
    )
    envelope = dict(event(1), source_patch=None, messages=[edited])
    store.apply_telegram_events([envelope])
    assert _generate(store)["overview"] == "До понедельника"
    store.apply_telegram_events([envelope])
    stale = dict(edited, text="Старая правка", edit_date=original["date"])
    store.apply_telegram_events([dict(envelope, event_seq=2, messages=[stale])])
    store.save_messages([stale])
    assert "cached_at_utc" in _generate(store)
    assert len(calls) == 2

    store.save_messages([dict(edited, message_id=2, text="Новое сообщение")])
    assert _generate(store)["overview"] == "Новое сообщение"
    assert len(calls) == 3
    store.save_messages([dict(
        edited, message_id=2, text="Правка legacy",
        edit_date="2026-10-14T16:00:00Z",
    )])
    assert _generate(store)["overview"] == "Правка legacy"
    assert len(calls) == 4


def test_concurrent_edit_prevents_stale_publication(
    tmp_path, monkeypatch, provider,
):
    respond, calls = provider
    store = storage.Storage(tmp_path / "main.db")
    store.save_messages([make_message(text="До пятницы")])

    def edit_during_generation(request, *, timeout):
        response = respond(request, timeout=timeout)
        storage.Storage(store.path).save_messages([
            make_message(
                text="До понедельника", edit_date="2026-10-14T15:00:00Z"
            )
        ])
        return response

    monkeypatch.setattr(agent, "urlopen", edit_during_generation)
    assert _generate(store)["overview"] == "До пятницы"
    with store._connect() as conn:
        count = conn.execute("SELECT COUNT(*) FROM summary_cache").fetchone()[0]
        assert count == 0
    monkeypatch.setattr(agent, "urlopen", respond)
    assert _generate(store)["overview"] == "До понедельника"
    assert "cached_at_utc" in _generate(store)
    assert len(calls) == 2


def test_different_response_model_is_not_cached(
    tmp_path, monkeypatch, provider,
):
    respond, calls = provider
    store = storage.Storage(tmp_path / "main.db")
    store.save_messages([make_message()])

    def fallback(request, *, timeout):
        with respond(request, timeout=timeout) as response:
            body = json.load(response)
        body["model"] = "fallback"
        return io.BytesIO(json.dumps(body).encode())

    monkeypatch.setattr(agent, "urlopen", fallback)
    assert "cached_at_utc" not in _generate(store)
    assert "cached_at_utc" not in _generate(store)
    assert len(calls) == 2


@pytest.mark.parametrize("reason", ["membership_check_failed", "left"])
def test_cache_hit_still_requires_membership_at_delivery(
    tmp_path, monkeypatch, provider, reason,
):
    _, calls = provider
    store = storage.Storage(tmp_path / "main.db")
    store.save_messages([make_message(text="Содержимое курса")])
    monkeypatch.setenv("ACADEMIX_DB", str(store.path))
    settings = ConfigParser(interpolation=None)
    settings.read_dict({
        "openrouter": {"api_key": "test-key", "model": "model-a"}
    })
    monkeypatch.setattr(settings, "read", lambda *args, **kwargs: [])
    monkeypatch.setattr(integration, "ConfigParser", lambda **kwargs: settings)
    check = AsyncMock(side_effect=[
        access.AccessDecision(True, "member"),
        access.AccessDecision(False, reason),
        access.AccessDecision(False, reason),
    ])
    monkeypatch.setattr(access.AsyncTelegramAccessChecker, "check", check)
    data = {
        "selected": [-1001], "summary_type": "full", "user_request": "",
        "period_start": _REQUEST.period_start,
        "period_end": _REQUEST.period_end,
    }
    first = integration._summarize(_REQUEST)
    assert "cached_at_utc" not in first
    hit = integration._summarize(_REQUEST)
    created = datetime.fromisoformat(hit["cached_at_utc"])
    zone = ZoneInfo("Europe/Moscow")

    async def run():
        queue = request_queue.RequestQueue(store.path)
        await queue.initialize()
        bot = AsyncMock()

        async def generate(bot, user_id, payload):
            status, chunks = await handlers.generate_summary(
                bot, user_id, payload, zone=zone
            )
            local_time = created.astimezone(zone).strftime("%d.%m.%Y %H:%M")
            assert f"Сохранённая сводка от {local_time}" in chunks[0][1]
            return status, chunks

        assert await queue.submit(bot, "cached", 1, 1, 1, data)
        assert await queue.process_next(bot, generate)
        assert "Содержимое курса" not in str(bot.send_message.await_args_list)
        status, chunks = await handlers.generate_summary(bot, 1, data)
        assert status == "failed"
        assert "Содержимое курса" not in chunks[0][1]

    asyncio.run(run())
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("count", "event_type"),
    [
        (1, "success"), (5, "success"), (20, "success"),
        (2, "cancel"), (2, "send_failure"), (2, "revoke"),
        (2, "provider_failure"),
    ],
)
def test_shared_generation_and_independent_delivery(
    tmp_path, monkeypatch, provider, count, event_type,
):
    respond, calls = provider
    store = storage.Storage(tmp_path / "main.db")
    store.save_messages([make_message(text="Содержимое курса")])
    monkeypatch.setenv("ACADEMIX_DB", str(store.path))
    settings = ConfigParser()
    settings.read_dict({
        "openrouter": {"api_key": "test-key", "model": "model-a"},
    })
    monkeypatch.setattr(settings, "read", lambda *args, **kwargs: [])
    monkeypatch.setattr(integration, "ConfigParser", lambda **kwargs: settings)
    release = threading.Event()
    revoked = set()
    sent = {}

    def block_provider(request, *, timeout):
        with respond(request, timeout=timeout) as response:
            raw = response.read()
        if not release.wait(10):
            raise TimeoutError("Test generation did not get released")
        if event_type == "provider_failure":
            raise TimeoutError("Provider timed out")
        return io.BytesIO(raw)

    async def check(chat_id, user_id):
        return access.AccessDecision(user_id not in revoked, "member")

    async def send(*, chat_id, text, **kwargs):
        if event_type == "send_failure" and chat_id == 102:
            sent[102] = []
            raise exceptions.TelegramNetworkError(
                methods.SendMessage(chat_id=chat_id, text=text), "offline"
            )
        sent.setdefault(chat_id, []).append(text)

    def subscribers():
        with store._connect() as conn:
            return conn.execute(
                "SELECT request_id FROM summary_subscriptions ORDER BY rowid"
            ).fetchall()

    monkeypatch.setattr(agent, "urlopen", block_provider)
    monkeypatch.setattr(
        access.AsyncTelegramAccessChecker, "check", AsyncMock(side_effect=check)
    )
    data = {
        "selected": [-1001], "summary_type": "full", "user_request": "",
        "period_start": _REQUEST.period_start,
        "period_end": _REQUEST.period_end,
    }

    async def run():
        workers = min(count, request_queue.REQUEST_WORKERS)
        queues = [request_queue.RequestQueue(store.path) for _ in range(workers)]
        bot = AsyncMock()
        bot.send_message.side_effect = send
        for queue in queues:
            await queue.initialize()
        for user in range(1, count + 1):
            assert await queues[0].submit(
                bot, str(user), user, 100 + user, user, data
            )

        tasks = [asyncio.create_task(
            queue.process_next(bot, handlers.generate_summary)
        ) for queue in queues]
        cancelled_user = None
        try:
            async with asyncio.timeout(8):
                while len(rows := await asyncio.to_thread(subscribers)) < workers:
                    await asyncio.sleep(0.02)
            if event_type == "cancel":
                # Cancel the initiator after everyone has joined.
                cancelled_user = int(rows[0]["request_id"])
                assert await queues[0].cancel(bot, cancelled_user)
            if event_type == "revoke":
                revoked.add(2)
        finally:
            release.set()
            await asyncio.gather(*tasks)

        queue = queues[0]
        while await queue.process_next(bot, handlers.generate_summary):
            pass
        with store._connect() as conn:
            rows = conn.execute(
                "SELECT user_id, status, delivery_status, next_chunk "
                "FROM summary_requests ORDER BY user_id"
            ).fetchall()
        assert len(calls) == 1
        for user, status, delivery, cursor in rows:
            address = 100 + user
            if user == cancelled_user:
                assert status == "cancelled" and delivery == "skipped"
                assert address not in sent
            elif event_type == "send_failure" and user == 2:
                assert (status, delivery, cursor) == ("ready", "pending", 0)
            else:
                assert delivery == "sent" and cursor == 1
                body, = sent[address]
                if user in revoked:
                    assert "Содержимое курса" not in body
                    assert "Доступ" in body
                elif event_type == "provider_failure":
                    assert status == "failed"
                    assert "Сводка заняла слишком много времени" in body
                else:
                    assert status == "ready" and "Содержимое курса" in body

        if event_type == "send_failure":
            with store._connect() as conn:
                conn.execute(
                    "UPDATE summary_requests SET delivery_retry_at = 0 "
                    "WHERE user_id = 2"
                )
            bot.send_message.side_effect = None
            bot.send_message.reset_mock()
            assert await queue.process_next(bot, handlers.generate_summary)
            assert bot.send_message.await_args.kwargs["chat_id"] == 102
            assert len(calls) == 1

    asyncio.run(run())


def test_shared_lease_fencing_and_revision_change(tmp_path):
    store = storage.Storage(tmp_path / "main.db")
    peer = storage.Storage(store.path)
    chat_id = -1001
    store.save_messages([make_message()])
    for user in (1, 2, 3, 4):
        assert store.requests.submit(
            str(user), user, user, user, {}, deadline_at=time.time() + 60,
        ) == "accepted"
    claims = [store.requests.claim(lease_seconds=45) for _ in range(4)]

    def join(database, index, revision):
        claim = claims[index]
        return database.summary_work.join(
            claim["request_id"], claim["claim_token"], chat_id, "key", revision,
            lease_seconds=30,
        )

    initial = join(store, 0, 1)
    assert initial.state == "owner"
    assert join(peer, 1, 1).state == "wait"
    with store._connect() as conn:
        conn.execute("UPDATE summary_work SET lease_until = 0")
    recovered = join(peer, 1, 1)
    assert recovered.state == "owner"
    assert recovered.work_id == initial.work_id
    assert not store.summary_work.finish(
        initial.work_id, initial.token, result={"overview": "expired"},
    )
    store.save_messages([
        make_message(text="Правка", edit_date="2026-10-14T16:00:00Z"),
    ])
    assert join(store, 2, 1).state == "refresh"
    current = join(store, 2, 2)
    assert current.state == "owner" and current.work_id != recovered.work_id
    assert peer.summary_work.finish(
        recovered.work_id, recovered.token, result={"overview": "old"},
        cacheable=True,
    )
    assert join(store, 0, 1).result == {"overview": "old"}
    with store._connect() as conn:
        assert conn.execute("SELECT 1 FROM summary_cache").fetchone() is None
    assert store.summary_work.finish(
        current.work_id, current.token, error_code="unavailable",
    )
    assert join(store, 2, 2).error_code == "unavailable"
    claim = claims[2]
    assert store.requests.retry(
        claim["request_id"], claim["claim_token"], next_attempt_at=time.time(),
    )
    claims[2] = store.requests.claim(lease_seconds=45)
    retry = join(peer, 3, 2)
    assert retry.state == "owner" and retry.work_id != current.work_id
    assert join(store, 2, 2).state == "wait"
