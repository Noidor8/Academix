"""Rehearses the SQLite CLI with WAL, Telegram replay and queue recovery."""

import asyncio
from contextlib import closing
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from unittest.mock import AsyncMock

import pytest

from academix.bot import request_queue
from academix.db import storage
from academix.telegram import delivery
from academix.telegram import inbox
from academix_agent import agent
from tests.test_telegram_pipeline import group_message, raw_update


_SCRIPT = Path(__file__).resolve().parents[1] / "scripts/sqlite_recovery.py"
_NOW = "2026-10-16T10:00:00Z"


def _run(*args: str | Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(_SCRIPT), *(str(arg) for arg in args)],
        capture_output=True, text=True, check=False,
    )


def _backup(
    main: Path, local_inbox: Path, bundle: Path,
) -> subprocess.CompletedProcess[str]:
    return _run(
        "backup", "--main", main, "--inbox", local_inbox,
        "--version", "test-release", "--mode", "v1", bundle,
    )


def test_restore_replays_telegram_and_resumes_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restores a pending event, a committed unacked event and a queue."""
    original = storage.Storage(tmp_path / "main.db")
    local_inbox = tmp_path / "inbox.db"
    captured = inbox.SqliteUpdateInbox(local_inbox)
    bundle = tmp_path / "bundle"
    restored = tmp_path / "restored"
    captured.open()
    with closing(captured):
        captured.store_poll(
            [raw_update(), raw_update(8, group_message(
                message_id=43, text="New assignment",
            ))],
            next_offset=9, succeeded_at_utc=_NOW,
        )
        events = captured.journal.pending(2, now=_NOW)
        assert len(original.apply_telegram_events(events[:1])[
            "accepted_event_ids"
        ]) == 1

        # Retain committed inbox pages in WAL with no subsequent writers.
        assert Path(f"{local_inbox}-wal").stat().st_size > 0
        requests = original.requests
        assert requests.submit(
            "ready", 1, 10, 11, {}, deadline_at=time.time() + 120,
        ) == "accepted"
        claim = requests.claim(lease_seconds=60)
        assert claim is not None
        assert requests.complete("ready", claim["claim_token"], "ready", [
            [None, "Already sent"], [None, "Remaining chunk"],
        ])
        attempt = requests.claim_delivery(lease_seconds=60)
        assert attempt is not None
        token = attempt["delivery_token"]
        assert requests.record_chunk("ready", token, 0)
        assert requests.finish_delivery("ready", token, retry_at=0)
        assert requests.submit(
            "queued", 2, 20, 21, {"selected": [-100123]},
            deadline_at=time.time() + 120,
        ) == "accepted"

        saved = _backup(original.path, local_inbox, bundle)
        assert saved.returncode == 0, saved.stderr

    result = _run("restore", bundle, restored)
    assert result.returncode == 0, result.stderr
    assert "integrity_check ok" in result.stdout
    store = storage.Storage(restored / "academix.db")
    resumed = inbox.SqliteUpdateInbox(restored / "telegram-inbox.sqlite3")
    resumed.open()
    with closing(resumed):
        assert resumed.get_state().next_offset == 9
        assert len(resumed.journal.pending(2, now=_NOW)) == 2

        apply_events = store.apply_telegram_events

        def apply(batch):
            report = apply_events(batch)
            assert len(report["duplicate_event_ids"]) == 1
            assert len(report["accepted_event_ids"]) == 1
            return report

        with monkeypatch.context() as patch:
            patch.setattr(store, "apply_telegram_events", apply)
            assert delivery.deliver_events(resumed, store, now=_NOW) == 2
        assert delivery.deliver_events(resumed, store, now=_NOW) == 0
        assert {row["message_id"] for row in store.get_messages(-100123)} == {
            42, 43,
        }

    def respond(request, *, timeout):
        data = json.loads(request.data)
        context = json.loads(data["messages"][-1]["content"])
        texts = {message["text"] for message in context["messages"]}
        assert texts == {"Assignment posted", "New assignment"}
        result = {
            "overview": "Summary of restored group",
            "homework": [], "deadlines": [], "key_points": [],
            "uncertainties": [],
        }
        return io.BytesIO(json.dumps({
            "model": "test-model",
            "choices": [{
                "message": {"content": json.dumps(result)},
                "finish_reason": "stop",
            }],
        }).encode())

    monkeypatch.setattr(agent, "urlopen", respond)

    async def generate(bot, user_id, payload):
        chat_id, = payload["selected"]
        request = agent.SummaryRequest(
            str(chat_id), "2026-10-15T00:00:00Z", "2026-10-17T00:00:00Z",
        )
        result = agent.summarize_cached(
            request, agent.OpenRouterClient("test-key", "test-model"), store,
        )
        return "ready", [[None, result["overview"]]]

    async def check_queue() -> None:
        queue = request_queue.RequestQueue(store.path)
        await queue.initialize()
        bot = AsyncMock()
        generator = AsyncMock(side_effect=generate)
        assert await queue.process_next(bot, generator)
        generator.assert_not_awaited()
        bot.send_message.assert_awaited_once_with(
            chat_id=10, text="Remaining chunk",
        )
        assert await queue.process_next(bot, generator)
        generator.assert_awaited_once()
        assert generator.await_args.args[:2] == (bot, 2)
        bot.send_message.assert_awaited_with(
            chat_id=20, text="Summary of restored group",
        )
        assert not await queue.process_next(bot, generator)

    asyncio.run(check_queue())
    assert original.requests.get_status("queued", 2) == "queued"


def test_legacy_queue_is_copied_and_failed_restore_publishes_nothing(
    tmp_path: Path,
) -> None:
    """Includes an old queue, rejects tampering and protects existing paths."""
    main = tmp_path / "main.sqlite"
    local_inbox = tmp_path / "inbox.db"
    legacy_queue = main.with_suffix(".requests.sqlite3")
    for path in (main, local_inbox, legacy_queue):
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute("CREATE TABLE sample (name TEXT)")
            conn.execute("INSERT INTO sample VALUES (?)", (path.name,))
    bundle = tmp_path / "bundle"
    result = _backup(main, local_inbox, bundle)
    assert result.returncode == 0, result.stderr
    metadata = json.loads((bundle / "manifest.json").read_text())
    assert metadata["application_version"] == "test-release"
    assert metadata["delivery_mode"] == "v1"
    assert len(metadata["files"]) == 3

    restored = tmp_path / "restored"
    result = _run("restore", bundle, restored)
    assert result.returncode == 0, result.stderr
    restored_queue = restored / "academix.requests.sqlite3"
    with closing(sqlite3.connect(restored_queue)) as conn:
        assert conn.execute("SELECT name FROM sample").fetchone() == (
            legacy_queue.name,
        )
    assert _run("restore", bundle, restored).returncode == 1
    assert _backup(main, local_inbox, bundle).returncode == 1

    (bundle / "academix.requests.sqlite3").write_bytes(b"damaged")
    retry = tmp_path / "retry"
    failure = _run("restore", bundle, retry)
    assert failure.returncode == 1
    assert "checksum mismatch" in failure.stderr
    assert not retry.exists()

    local_inbox.write_bytes(b"damaged")
    failure = _backup(main, local_inbox, retry)
    assert failure.returncode == 1
    assert not retry.exists()
