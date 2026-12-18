"""Checks provider limits, D2 deferral, and source isolation for A1–A4."""

import asyncio
import datetime
from email import utils as email_utils
import json
import pathlib
import time
import types
from unittest import mock

import pytest

from academix.bot import course_aliases
from academix.bot import generation_config
from academix.bot import handlers
from academix.bot import integration
from academix.bot import request_queue
from academix.db import generation_limits
from academix.db import requests
from academix.db import storage
from academix_agent import agent
from academix_agent import async_generation


_CHAT_ID = -1001234567890
_START = "2026-10-14T00:00:00+00:00"
_END = "2026-10-15T00:00:00+00:00"
_MODEL = "primary-test"


def _message(
    message_id: int, text: str, *, chat_id: int = _CHAT_ID,
    date: str = "2026-10-14T10:00:00Z", reply_to: int | None = None,
) -> dict:
    return {
        "chat_id": chat_id, "chat_title": "Линейная алгебра",
        "message_id": message_id, "author_name": "Преподаватель",
        "date": date, "text": text, "reply_to_message_id": reply_to,
    }


def _result(source: str = "2") -> str:
    return json.dumps({
        "overview": "Краткий обзор.",
        "homework": [{
            "title": "ДЗ", "description": "Сделать работу", "deadline": None,
            "source_message_ids": [source],
        }],
        "deadlines": [], "key_points": [], "uncertainties": [],
    })


def test_reply_parents_are_scoped_and_need_a_period_anchor(
    tmp_path: pathlib.Path,
) -> None:
    store = storage.Storage(tmp_path / "main.db")
    store.save_messages([
        _message(1, "Стартовая работа", date="2026-10-13T10:00:00Z"),
        _message(1, "Другой курс", chat_id=_CHAT_ID - 1),
        _message(2, "Перенос до среды.", reply_to=1),
        _message(3, "Другой ответ", reply_to=4),
        _message(4, "После периода", date=_END),
    ])
    rows = store.get_messages_in_window(
        [_CHAT_ID], _START, _END, include_reply_parents=True,
    )
    request = agent.SummaryRequest(str(_CHAT_ID), _START, _END)
    context = agent.prepare_context(request, agent.messages_from_rows(rows))
    assert context is not None
    data = json.loads(context.user_prompt)
    assert [row["id"] for row in data["messages"]] == ["2", "3"]
    assert [row["id"] for row in data["reply_parents"]] == ["1"]
    assert "Другой курс" not in context.user_prompt
    assert "После периода" not in context.user_prompt
    with pytest.raises(agent.AgentError) as caught:
        context.parse(_result("1"))
    assert caught.value.code == "invalid_sources"


def test_oversized_context_skips_provider() -> None:
    client = mock.Mock()
    request = agent.SummaryRequest(str(_CHAT_ID), _START, _END)
    large = agent.Message("1", _START, "Fixture", "х" * 100_001)
    with pytest.raises(agent.AgentError) as caught:
        agent.Summarizer(client).summarize(request, [large])
    assert caught.value.code == "context_too_large"
    client.complete.assert_not_called()


def test_capacity_and_first_claim_deadline(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = storage.Storage(tmp_path / "main.db")
    clock = [100.0]
    monkeypatch.setattr(
        requests, "time", types.SimpleNamespace(time=lambda: clock[0]),
    )
    options = {"deadline_at": 200.0, "queue_deadline_at": 110.0, "capacity": 1}
    assert store.requests.submit("a", 1, 1, 1, {}, **options) == "accepted"
    assert store.requests.submit("a", 1, 1, 1, {}, **options) == "duplicate"
    assert store.requests.submit("b", 1, 1, 1, {}, **options) == "busy"
    assert store.requests.submit("c", 2, 2, 2, {}, **options) == "full"

    clock[0] = 111.0
    assert store.requests.claim(lease_seconds=10) is None
    assert store.requests.get_status("a", 1) == "failed"
    options["queue_deadline_at"] = 120.0
    assert store.requests.submit("c", 2, 2, 2, {}, **options) == "accepted"


def test_multiple_sqlite_workers_share_rate_and_recovery_probe(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = storage.Storage(tmp_path / "main.db")
    first = store.generation_limits
    second = storage.Storage(store.path).generation_limits
    clock = [100.0]
    monkeypatch.setattr(
        generation_limits, "time", types.SimpleNamespace(time=lambda: clock[0])
    )
    options = {"interval": 2.0, "probe_lease": 5.0}
    original = first.acquire(**options)
    assert original == generation_limits.Permit()
    assert second.acquire(**options).delay == 2

    first.record(
        original, error_code="unavailable", retry_after=None,
        failure_threshold=1, cooldown=10,
    )
    assert second.acquire(**options).pause_code == "unavailable"
    clock[0] = 110.0
    probe = second.acquire(**options)
    assert probe.probe_token is not None
    assert first.acquire(**options).delay == 5
    first.record(
        original, error_code=None, retry_after=None,
        failure_threshold=1, cooldown=10,
    )
    assert first.acquire(**options).probe_token is None
    second.record(
        probe, error_code="rate_limit", retry_after=60,
        failure_threshold=1, cooldown=10,
    )
    assert first.acquire(**options).delay == 60
    clock[0] = 170.0
    probe = first.acquire(**options)
    first.record(
        probe, error_code=None, retry_after=None, failure_threshold=1,
        cooldown=10,
    )
    assert second.acquire(**options).pause_code is None


def test_provider_codes_and_retry_after() -> None:
    future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(
        seconds=30
    )
    retry = agent.provider_error(429, {}, email_utils.format_datetime(future))
    assert retry.code == "rate_limit" and 27 <= retry.retry_after <= 30
    assert agent.provider_error(503, {}, "12").retry_after == 12
    assert agent.provider_error(401, {}, None).code == "configuration"
    assert agent.provider_error(400, {
        "error": {"code": "context_length_exceeded"},
    }, None).code == "context_too_large"
    assert agent.provider_error(413, {}, None).code == "context_too_large"


def test_parallel_limit_is_shared_and_model_failures_are_isolated(
    tmp_path, monkeypatch,
) -> None:
    store = storage.Storage(tmp_path / "main.db")
    first = store.generation_limits
    second = storage.Storage(store.path).generation_limits
    clock = [100.0]
    monkeypatch.setattr(
        generation_limits, "time", types.SimpleNamespace(time=lambda: clock[0]),
    )
    assert not first.acquire_parallel(model="primary", calls_per_minute=2).delay
    assert not second.acquire_parallel(model="backup", calls_per_minute=2).delay
    assert first.acquire_parallel(model="backup", calls_per_minute=2).delay == 60
    for _ in range(2):
        first.record_parallel(
            model="primary", error_code="timeout", failure_threshold=2,
            cooldown=90,
        )
    clock[0] += 60
    assert second.acquire_parallel(
        model="primary", calls_per_minute=2,
    ).pause_code == "timeout"
    assert not second.acquire_parallel(model="backup", calls_per_minute=2).delay
    clock[0] += 30
    assert not first.acquire_parallel(model="primary", calls_per_minute=2).delay


def test_parallel_retry_after_only_pauses_that_key(tmp_path, monkeypatch):
    store = storage.Storage(tmp_path / "main.db")
    limits = store.generation_limits
    clock = [100.0]
    monkeypatch.setattr(
        generation_limits, "time", types.SimpleNamespace(time=lambda: clock[0]),
    )
    limits.record_parallel(
        model="primary", error_code="rate_limit", failure_threshold=3,
        cooldown=30, key_id="first", retry_after=90,
    )
    paused = limits.acquire_parallel(
        model="backup", calls_per_minute=10, key_id="first",
    )
    assert paused.pause_code == "rate_limit" and paused.delay == 90
    assert not limits.acquire_parallel(
        model="primary", calls_per_minute=10, key_id="second",
    ).delay
    clock[0] += 90
    assert not limits.acquire_parallel(
        model="primary", calls_per_minute=10, key_id="first",
    ).delay


def test_aliases_only_match_the_authorized_catalog() -> None:
    names, request = course_aliases.parse("Курсы: линал, физика\nвчера")
    assert request == "вчера"
    assert course_aliases.resolve(
        names, {-1: "Линейная алгебра · 1", -2: "Физика"}
    ) == ([-1, -2], False)
    assert course_aliases.resolve(
        names, {-1: "Линейная алгебра · 1", -3: "Линейная алгебра · 2"},
    ) == ([], True)


def test_d4_waiter_yields_worker_and_keeps_attempt_budget(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "main.db"
    store = storage.Storage(path)
    store.save_messages([_message(2, "Сделать работу.")])
    monkeypatch.setenv("ACADEMIX_DB", str(path))
    clients = (agent.OpenRouterClient("test", _MODEL),)
    monkeypatch.setattr(integration, "_configured_clients", lambda: clients)

    async def run() -> None:
        release = asyncio.Event()
        fast_delivered = asyncio.Event()
        all_delivered = asyncio.Event()
        bodies = {}

        async def respond(session, client, prompt, user_prompt):
            if json.loads(user_prompt)["student_request"] == "Медленный":
                await release.wait()
            client.response_model = client.model
            return _result()

        async def member(chat_id, user_id, **kwargs):
            return {"status": "member", "user": {"id": user_id}}

        async def send(*, chat_id, text, **kwargs):
            bodies[chat_id] = text
            if chat_id == 3:
                fast_delivered.set()
            if len(bodies) == 3:
                all_delivered.set()

        monkeypatch.setattr(async_generation, "complete", respond)
        queue = request_queue.RequestQueue(path)
        await queue.initialize()
        queue.generation = async_generation.Generation(
            mock.Mock(), store, calls_per_minute=60000, failure_threshold=3,
            cooldown=10, attempt_seconds=15,
        )
        bot = mock.AsyncMock()
        bot.get_chat_member.side_effect = member
        bot.send_message.side_effect = send
        for user, wish in enumerate(("Медленный", "Медленный", "Быстрый"), 1):
            assert await queue.submit(bot, str(user), user, user, user, {
                "selected": [_CHAT_ID], "summary_type": "full",
                "period_start": _START, "period_end": _END,
                "user_request": wish,
            })

        worker = asyncio.create_task(queue.run(bot, handlers.generate_summary))
        try:
            async with asyncio.timeout(5):
                await fast_delivered.wait()
                assert list(bodies) == [3]
                release.set()
                await all_delivered.wait()
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    asyncio.run(run())
    with store._connect() as conn:
        counts = conn.execute(
            "SELECT attempt_count FROM summary_requests ORDER BY user_id"
        ).fetchall()
    assert [row[0] for row in counts] == [1, 1, 1]


def test_fallback_is_rate_limited_and_only_validated_output_is_cached(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = storage.Storage(tmp_path / "main.db")
    store.save_messages([_message(2, "Сделать работу.")])
    request = agent.SummaryRequest(str(_CHAT_ID), _START, _END)
    clients = (
        agent.OpenRouterClient("test", _MODEL),
        agent.OpenRouterClient("test", "reserve-test:free"),
    )
    seen = []

    async def respond(session, client, prompt, user_prompt):
        seen.append(client.model)
        client.response_model = client.model
        if client.model == _MODEL:
            return _result("999")
        return _result()

    monkeypatch.setattr(async_generation, "complete", respond)

    async def run() -> None:
        generation = async_generation.Generation(
            mock.Mock(), store, calls_per_minute=60000, failure_threshold=3,
            cooldown=10, attempt_seconds=15,
        )
        for user in (1, 2):
            assert store.requests.submit(
                str(user), user, user, user, {}, deadline_at=time.time() + 50,
            ) == "accepted"
            claim = store.requests.claim(lease_seconds=15)
            claimed = agent.SummaryRequest(
                request.chat_id, request.period_start, request.period_end,
                queue_claim=(claim["request_id"], claim["claim_token"]),
            )
            result = await generation.summarize(claimed, clients)
            assert result["homework"][0]["source_message_ids"] == ["2"]
            assert ("cached_at_utc" in result) is (user == 2)

    asyncio.run(run())
    assert seen == [_MODEL, "reserve-test:free"]


@pytest.mark.parametrize(
    "mode", ["fast", "slow", "invalid", "rate_limit", "backup_wins"],
)
def test_parallel_provider_pairs(tmp_path, monkeypatch, mode) -> None:
    store = storage.Storage(tmp_path / "main.db")
    clients = tuple(
        agent.OpenRouterClient(f"fixture-{index}", _MODEL)
        for index in range(4)
    )
    starts = set()
    cancelled = set()

    async def run() -> None:
        first_ready = asyncio.Event()
        backup_ready = asyncio.Event()

        async def respond(session, client, prompt, user_prompt):
            index = clients.index(client)
            starts.add(index)
            if {0, 1} <= starts:
                first_ready.set()
            if {2, 3} <= starts:
                backup_ready.set()
            await first_ready.wait()
            client.response_model = client.model
            if index < 2 and mode == "rate_limit":
                raise agent.AgentError(
                    "Simulated quota response", code="rate_limit",
                    retry_after=3,
                )
            if index < 2 and mode == "invalid":
                return _result("999")
            if index == 0 and mode == "fast":
                return _result()
            if index == 0 and mode == "backup_wins":
                try:
                    await backup_ready.wait()
                    await asyncio.sleep(0.1)
                    return _result()
                finally:
                    if asyncio.current_task().cancelling():
                        cancelled.add(index)
            if index == 2:
                await backup_ready.wait()
                return _result()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.add(index)

        monkeypatch.setattr(async_generation, "complete", respond)
        generation = async_generation.Generation(
            mock.Mock(), store, calls_per_minute=60000, failure_threshold=3,
            cooldown=10, attempt_seconds=15,
            backup_delay=0.05 if mode in {"slow", "backup_wins"} else 10,
        )
        request = agent.SummaryRequest(str(_CHAT_ID), _START, _END)
        context = agent.prepare_context(
            request, [agent.Message("2", _START, "Fixture", "Задание")],
        )
        assert context is not None
        async with asyncio.timeout(3):
            result, cacheable = await generation._generate(
                "test", clients, "prompt", context,
            )
            assert result.homework[0].source_message_ids == ["2"]
            assert cacheable

    asyncio.run(run())
    if mode == "fast":
        assert starts == {0, 1}
        assert cancelled == {1}
    elif mode == "rate_limit":
        assert starts == {0, 1, 2, 3}
    elif mode == "invalid":
        assert starts == {0, 1, 2, 3}
        assert cancelled == {3}
    else:
        assert starts == {0, 1, 2, 3}
        assert cancelled == {0, 1, 3}


def test_parallel_settings_require_four_distinct_keys(monkeypatch) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "fixture-0")
    monkeypatch.setenv("OPENROUTER_MODEL", "primary:free")
    monkeypatch.setenv("OPENROUTER_FALLBACK_MODEL", "backup:free")
    monkeypatch.setenv("OPENROUTER_FALLBACK_REASONING_EFFORT", "low")
    monkeypatch.setenv(
        "OPENROUTER_ADDITIONAL_API_KEYS", "fixture-1,fixture-2,fixture-3",
    )
    for name in ("QUEUE_SECONDS", "ATTEMPT_SECONDS", "MAX_ATTEMPTS"):
        monkeypatch.delenv(f"ACADEMIX_SUMMARY_{name}", raising=False)
    clients = integration._configured_clients()
    assert [client.model for client in clients] == [
        "primary:free", "primary:free", "backup:free", "backup:free",
    ]
    assert [client.generation_options().get("reasoning") for client in clients] == [
        None, None, {"effort": "low"}, {"effort": "low"},
    ]
    limits = generation_config.GenerationConfig.from_env()
    assert limits.lifetime == 90 and limits.max_attempts == 1

    monkeypatch.setenv(
        "OPENROUTER_ADDITIONAL_API_KEYS", "fixture-0,fixture-2,fixture-3",
    )
    with pytest.raises(agent.AgentError) as caught:
        integration._configured_clients()
    assert caught.value.code == "configuration"
