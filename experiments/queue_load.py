"""Measures D2/D4 worker behavior with synthetic input and a local fake API."""

import argparse
import asyncio
from collections.abc import AsyncIterator
import contextlib
import datetime
import hashlib
import json
import math
import os
import pathlib
import sqlite3
import statistics
import subprocess
import tempfile
import time
from typing import Any
from unittest import mock

import aiohttp
from aiohttp import web

from academix.bot import generation_config
from academix.bot import handlers
from academix.bot import integration
from academix.bot import request_queue
from academix.db import storage
from academix_agent import agent
from academix_agent import async_generation


_CHAT_ID = -1001234567890
_MODEL = "simulated-model"
_SENTINEL = "Учебная сводка"
_PAYLOAD = {
    "selected": [_CHAT_ID], "summary_type": "full", "user_request": "",
    "period_start": "2026-10-14T00:00:00Z",
    "period_end": "2026-10-15T00:00:00Z",
}


class Telegram:
    """Records status and delivery timestamps for synthetic users."""

    def __init__(self) -> None:
        self.started: dict[int, float] = {}
        self.sent: dict[int, list[str]] = {}
        self.finished: dict[int, float] = {}
        self.retry_panels = 0

    async def get_chat_member(
        self, chat_id: int, user_id: int, *, request_timeout: float,
    ) -> dict[str, Any]:
        return {"status": "member", "user": {"id": user_id}}

    async def edit_message_text(
        self, *, text: str, chat_id: int, message_id: int, **kwargs: Any,
    ) -> None:
        if text == request_queue.STATUSES["running"]:
            self.started.setdefault(chat_id, time.monotonic())
        if text == request_queue.STATUSES["retrying"]:
            self.retry_panels += 1

    async def send_message(
        self, *, chat_id: int, text: str, **kwargs: Any,
    ) -> None:
        self.sent.setdefault(chat_id, []).append(text)
        self.finished[chat_id] = time.monotonic()


class FakeProvider:
    """Presents one planned failure and records starts at the HTTP boundary."""

    def __init__(self, scenario: str) -> None:
        self.scenario = scenario
        self.starts: list[float] = []

    async def respond(self, request: web.Request) -> web.Response:
        self.starts.append(time.monotonic())
        data = await request.json()
        if len(self.starts) == 1:
            if self.scenario == "429":
                return web.json_response(
                    {"error": {"code": 429}}, status=429,
                    headers={"Retry-After": "3"},
                )
            if self.scenario == "503":
                return web.json_response({"error": {"code": 503}}, status=503)
            if self.scenario == "timeout":
                await asyncio.sleep(0.35)
        answer = {
            "overview": _SENTINEL,
            "homework": [{
                "title": "Лабораторная", "description": "Собрать результаты",
                "deadline": "до пятницы", "source_message_ids": ["12"],
            }],
            "deadlines": [], "key_points": [], "uncertainties": [],
        }
        return web.json_response({
            "model": data["model"], "choices": [{
                "message": {"content": json.dumps(answer, ensure_ascii=False)},
                "finish_reason": "stop",
            }],
        })


@contextlib.asynccontextmanager
async def _fake_endpoint(provider: FakeProvider) -> AsyncIterator[str]:
    server = web.Application()
    server.router.add_post("/chat/completions", provider.respond)
    runner = web.AppRunner(server)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        host, port = runner.addresses[0]
        yield f"http://{host}:{port}"
    finally:
        await runner.cleanup()


def _rows(store: storage.Storage) -> list[dict[str, Any]]:
    with store._connect() as conn:
        return [
            dict(row) for row in conn.execute(
                """SELECT request_id, status, delivery_status, attempt_count,
                          next_chunk FROM summary_requests ORDER BY user_id"""
            )
        ]


def _percentiles(values: list[float]) -> dict[str, float]:
    ordered = sorted(values)
    return {
        "median": round(statistics.median(ordered), 4),
        "p95": round(ordered[math.ceil(0.95 * len(ordered)) - 1], 4),
    }


async def _exercise(
    count: int, scenario: str, db_path: pathlib.Path,
    provider: FakeProvider | None, clients: tuple[agent.OpenRouterClient, ...],
) -> dict[str, Any]:
    simulated = provider is not None
    limits = generation_config.GenerationConfig(
        calls_per_minute=300 if simulated else 10,
        attempt_seconds=15 if simulated else 70,
        max_attempts=3 if simulated else 1,
    )
    store = storage.Storage(db_path)
    store.save_messages([{
        "chat_id": _CHAT_ID, "chat_title": "Синтетический курс",
        "message_id": 12, "author_name": "Преподаватель",
        "date": "2026-10-14T09:00:00Z",
        "text": "Лабораторная: соберите результаты до пятницы.",
    }])
    queue = request_queue.RequestQueue(db_path, limits)
    await queue.initialize()
    bot = Telegram()
    submitted = {}
    for user in range(1, count + 1):
        wish = f"Группа {user}" if scenario == "distinct" else ""
        await queue.submit(
            bot, str(user), user, user, user,
            {**_PAYLOAD, "user_request": wish},
        )
        submitted[user] = time.monotonic()

    if scenario == "restart":
        claim = store.requests.claim(lease_seconds=0.1)
        assert claim is not None
        await asyncio.sleep(0.12)
        queue = request_queue.RequestQueue(db_path, limits)
        await queue.initialize()

    outage_count = 0
    if scenario == "db-outage":
        original = queue._store.claim

        def claim_after_outage(**kwargs):
            nonlocal outage_count
            if not outage_count:
                outage_count += 1
                raise sqlite3.OperationalError("simulated database outage")
            return original(**kwargs)

        queue._store.claim = claim_after_outage

    live_calls = 0

    async def record_call(*args: Any, **kwargs: Any) -> str:
        nonlocal live_calls
        live_calls += 1
        return await original_complete(*args, **kwargs)

    original_complete = async_generation.complete
    async with aiohttp.ClientSession(trust_env=not simulated) as session:
        queue.generation = async_generation.Generation(
            session, store, calls_per_minute=limits.calls_per_minute,
            failure_threshold=limits.failure_threshold,
            cooldown=limits.cooldown,
            attempt_seconds=limits.attempt_seconds,
        )
        with (
            mock.patch.object(integration, "_configured_clients",
                              return_value=clients),
            mock.patch.object(async_generation, "complete", record_call),
        ):
            worker = asyncio.create_task(
                queue.run(bot, handlers.generate_summary)
            )
            try:
                async with asyncio.timeout(25 if simulated else 75):
                    while True:
                        rows = await asyncio.to_thread(_rows, store)
                        if all(
                            row["delivery_status"] == "sent" for row in rows
                        ):
                            break
                        await asyncio.sleep(0.02)
            finally:
                worker.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await worker

    assert len(rows) == count
    assert len(bot.finished) == count
    assert all(len(messages) == 1 for messages in bot.sent.values())
    ready = sum(row["status"] == "ready" for row in rows)
    call_count, minimum_gap = live_calls, None
    if provider is not None:
        assert ready == count
        call_count = len(provider.starts)
        expected = count if scenario == "distinct" else 1
        if scenario in {"429", "503", "timeout"}:
            expected += 1
            assert bot.retry_panels >= 1
        assert call_count == expected, (scenario, call_count, expected)
        if call_count > 1:
            minimum_gap = min(
                after - before for before, after in zip(
                    provider.starts, provider.starts[1:],
                )
            )
            assert minimum_gap >= 0.19
        if scenario == "429":
            assert minimum_gap is not None and minimum_gap >= 3
        if scenario == "restart":
            assert max(row["attempt_count"] for row in rows) >= 2
    return {
        "scenario": scenario, "users": count, "ready": ready,
        "error": count - ready, "llm_calls": call_count,
        "wait_seconds": _percentiles([
            bot.started[user] - submitted[user] for user in submitted
        ]),
        "total_seconds": _percentiles([
            bot.finished[user] - submitted[user] for user in submitted
        ]),
        "min_llm_call_gap_seconds": round(minimum_gap, 4)
        if minimum_gap is not None else None,
        "retry_panels": bot.retry_panels, "db_claim_failures": outage_count,
        "attempt_counts": [row["attempt_count"] for row in rows],
        "status_counts": {
            status: sum(row["status"] == status for row in rows)
            for status in sorted({row["status"] for row in rows})
        },
        "result": next(iter(bot.sent.values())) if not simulated else None,
    }


async def run(live: bool) -> list[dict[str, Any]]:
    """Runs the scenarios in fresh databases, using only synthetic content."""
    scenarios = [
        (1, "distinct"), (5, "distinct"), (20, "distinct"), (20, "shared"),
        (1, "429"), (1, "503"), (1, "timeout"), (1, "db-outage"),
        (1, "restart"),
    ]
    if live:
        scenarios = [(1, "openrouter")]
    results = []
    with tempfile.TemporaryDirectory() as root:
        for index, (count, scenario) in enumerate(scenarios):
            db_path = pathlib.Path(root) / f"{index}.sqlite3"
            with mock.patch.dict(os.environ, {"ACADEMIX_DB": str(db_path)}):
                if live:
                    clients = integration._configured_clients()[:1]
                    if not clients[0].model.endswith(":free"):
                        raise ValueError("The live run requires a free model")
                    row = await _exercise(
                        count, scenario, db_path, None, clients,
                    )
                    row["model"] = clients[0].model
                else:
                    provider = FakeProvider(scenario)
                    async with _fake_endpoint(provider) as endpoint:
                        client = agent.OpenRouterClient(
                            "simulated", _MODEL, endpoint, timeout=0.2
                            if scenario == "timeout" else 3,
                        )
                        row = await _exercise(
                            count, scenario, db_path, provider, (client,),
                        )
                results.append(row)
                print(scenario, count, row["status_counts"], flush=True)
    return results


def main() -> None:
    """Writes one auditable load or live-smoke measurement artifact."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args()
    root = pathlib.Path(__file__).resolve().parents[1]
    result = {
        "code_sha256": {
            name: hashlib.sha256((root / name).read_bytes()).hexdigest()
            for name in (
                "src/academix_agent/async_generation.py",
                "src/academix/bot/request_queue.py",
                "experiments/queue_load.py",
            )
        },
        "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "base_commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True,
            cwd=pathlib.Path(__file__).resolve().parent,
        ).strip(),
        "worker_count": generation_config.GenerationConfig.workers,
        "simulated": not args.live,
        "queue_limits": {"rpm": 10 if args.live else 300},
        "measurements": asyncio.run(run(args.live)),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as destination:
        json.dump(result, destination, ensure_ascii=False, indent=2)
        destination.write("\n")


if __name__ == "__main__":
    main()
