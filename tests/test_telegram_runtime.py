"""Tests the bot polling and collector lifecycle."""

from __future__ import annotations

import asyncio
import contextlib
import multiprocessing
import pathlib
import sqlite3
import sys
import zoneinfo

import aiogram
from aiogram import methods, types
from aiogram.client.session import base
import pytest

PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from academix.bot import __main__ as bot_entry
from academix.db import storage as db_storage
from academix.telegram import inbox, receiver, worker
from tests import telegram_worker_helpers


@pytest.fixture(autouse=True)
def _legacy_delivery_mode(monkeypatch):
    """Exercise the legacy collector and its save_messages adapters."""
    monkeypatch.setenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "legacy")


class OfflineTelegramSession(base.BaseSession):
    """Run the real aiogram middleware chain without network access."""

    async def close(self):
        pass

    async def stream_content(self, *args, **kwargs):
        raise AssertionError("Unexpected file download")
        yield b""

    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, methods.GetWebhookInfo):
            return types.WebhookInfo(
                url="", has_custom_certificate=False, pending_update_count=0
            )
        if isinstance(method, methods.GetMe):
            return types.User(
                id=123456, is_bot=True, first_name="Test", username="test_bot"
            )
        if isinstance(method, methods.GetUpdates):
            return await self.get_updates(bot, method)
        raise AssertionError(
            f"Unexpected Telegram method: {type(method).__name__}"
        )

    async def get_updates(self, bot, method):
        raise NotImplementedError


@pytest.mark.parametrize(
    "collector_fails", [False, True], ids=["normal-stop", "collector-error"]
)
def test_application_entry_closes_session_after_runtime_finishes(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    collector_fails: bool,
) -> None:
    monkeypatch.setenv(
        "ACADEMIX_TELEGRAM_INBOX", str(tmp_path / "inbox.sqlite3")
    )
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "messages.sqlite3"))
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "academix.db")
    monkeypatch.delenv("ACADEMIX_DB_SOURCE", raising=False)
    if collector_fails:
        monkeypatch.setattr(
            worker,
            "_collector_entry",
            telegram_worker_helpers.faulting_collector,
        )
        monkeypatch.setenv("TEST_COLLECTOR_RETURNS", "0")
        monkeypatch.delenv("TEST_COLLECTOR_WAIT_FOR_POLL", raising=False)
    monkeypatch.setattr(
        bot_entry.config,
        "load_config",
        lambda: {
            "token": "123456:TEST_TOKEN",
            "timezone": zoneinfo.ZoneInfo("UTC"),
            "proxy": None,
        },
    )

    async def scenario():
        poll_started = asyncio.Event()
        dispatchers = []

        class TelegramSession(OfflineTelegramSession):
            closed = False

            async def close(self):
                self.closed = True

            async def get_updates(self, bot, method):
                poll_started.set()
                await asyncio.Event().wait()

        session = TelegramSession()

        real_dispatcher = aiogram.Dispatcher

        def dispatcher_factory(**kwargs):
            dispatcher = real_dispatcher(**kwargs)
            dispatchers.append(dispatcher)
            return dispatcher

        monkeypatch.setattr(
            bot_entry.aiogram_aiohttp, "AiohttpSession", lambda **kwargs: session
        )
        monkeypatch.setattr(bot_entry.aiogram, "Dispatcher", dispatcher_factory)
        application = asyncio.create_task(bot_entry.main())
        try:
            if collector_fails:
                with pytest.raises(RuntimeError, match="collector"):
                    await asyncio.wait_for(application, timeout=10)
            else:
                await asyncio.wait_for(poll_started.wait(), timeout=5)
                await dispatchers[0].stop_polling()
                await asyncio.wait_for(application, timeout=5)
            assert session.closed
            assert len(session.middleware) == 0
        finally:
            if not application.done() and dispatchers:
                with contextlib.suppress(RuntimeError):
                    await dispatchers[0].stop_polling()
            await asyncio.gather(application, return_exceptions=True)

    asyncio.run(scenario())


def test_runtime_keeps_receiving_during_database_lock_then_saves_latest_edit(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    inbox_path = tmp_path / "inbox.sqlite3"
    database_path = tmp_path / "messages.sqlite3"
    failed_save = tmp_path / "database-lock-observed"
    monkeypatch.setenv("ACADEMIX_TELEGRAM_INBOX", str(inbox_path))
    monkeypatch.setenv("ACADEMIX_DB", str(database_path))
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "locked_telegram_store")
    monkeypatch.setenv("ACADEMIX_DB_SOURCE", str(tmp_path))
    monkeypatch.setenv("TEST_DB_LOCK_OBSERVED", str(failed_save))
    monkeypatch.syspath_prepend(str(tmp_path))
    # Keep real SQLite transactions, schema, upsert and normalization. Only
    # shorten SQLite's lock wait so the test observes a failed save promptly.
    (tmp_path / "locked_telegram_store.py").write_text(
        "import os\n"
        "import sqlite3\n"
        "from contextlib import contextmanager\n"
        "from pathlib import Path\n"
        "from academix.db.storage import Storage\n"
        "class FastLockStore(Storage):\n"
        "    @contextmanager\n"
        "    def _connect(self):\n"
        "        with super()._connect() as connection:\n"
        "            connection.execute('PRAGMA busy_timeout = 1')\n"
        "            yield connection\n"
        "def save_messages(messages):\n"
        "    try:\n"
        "        return FastLockStore().save_messages(messages)\n"
        "    except sqlite3.OperationalError:\n"
        "        Path(os.environ['TEST_DB_LOCK_OBSERVED']).touch()\n"
        "        raise\n",
        encoding="utf-8",
    )
    storage = db_storage.Storage(database_path)

    async def scenario():
        children_before = {
            process.pid for process in multiprocessing.active_children()
        }
        buffered = asyncio.Event()
        private_received = asyncio.Event()
        handled_private = []

        def update(update_id, *, text, edit_date=None, private=False):
            message = {
                "message_id": 41,
                "date": 1792051200,
                "chat": (
                    {"id": 1234, "type": "private"}
                    if private
                    else {
                        "id": -100123,
                        "type": "supergroup",
                        "title": "Study",
                    }
                ),
                "from": {"id": 1234, "is_bot": False, "first_name": "Student"},
                "text": text,
            }
            if edit_date is not None:
                message["edit_date"] = edit_date
            return {
                "update_id": update_id,
                "edited_message" if edit_date else "message": message,
            }

        class TelegramSession(OfflineTelegramSession):
            def __init__(self):
                super().__init__()
                self.offsets = []

            async def get_updates(self, bot, method):
                self.offsets.append(method.offset)
                if method.offset is None:
                    payloads = [update(7, text="Original deadline")]
                elif method.offset == 8:
                    # The next batch arrives while the main DB is still locked,
                    # after a genuine SQLite error in the collector.
                    while not failed_save.exists():
                        await asyncio.sleep(0.01)
                    newest = update(
                        8, text="Latest deadline", edit_date=1792058400
                    )
                    payloads = [
                        newest,
                        newest,  # Exact update_id replay.
                        update(9, text="Stale deadline", edit_date=1792054800),
                        update(10, text="Private request", private=True),
                    ]
                else:
                    buffered.set()
                    await asyncio.Event().wait()
                return [
                    types.Update.model_validate(payload, context={"bot": bot})
                    for payload in payloads
                ]

        session = TelegramSession()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        dispatcher = aiogram.Dispatcher()

        @dispatcher.message()
        async def private_handler(message):
            handled_private.append((message.chat.id, message.text))
            private_received.set()

        # This connection blocks main DB writers, not the independent inbox.
        blocker = sqlite3.connect(database_path)
        blocker.execute("BEGIN IMMEDIATE")
        runtime = asyncio.create_task(receiver.run(bot, dispatcher))
        try:
            await asyncio.wait_for(buffered.wait(), timeout=10)
            await asyncio.wait_for(private_received.wait(), timeout=5)
            assert failed_save.exists()
            assert not runtime.done(), "Temporary DB lock stopped the runtime"
            assert session.offsets == [None, 8, 11]
            with contextlib.closing(sqlite3.connect(inbox_path)) as connection:
                assert connection.execute(
                    "SELECT update_id, processed_at_utc FROM telegram_updates "
                    "ORDER BY update_id"
                ).fetchall() == [(7, None), (8, None), (9, None)]
            assert storage.get_messages(limit=None) == []
            assert handled_private == [(1234, "Private request")]

            blocker.rollback()

            async def wait_for_delivery():
                while True:
                    with contextlib.closing(
                        sqlite3.connect(inbox_path)
                    ) as connection:
                        if (
                            connection.execute(
                                "SELECT COUNT(*) FROM telegram_updates WHERE "
                                "processed_at_utc IS NULL"
                            ).fetchone()[0]
                            == 0
                        ):
                            return
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(wait_for_delivery(), timeout=10)
            records = storage.get_messages(limit=None)
            assert len(records) == 1
            record = records[0]
            assert (record["chat_id"], record["message_id"]) == (-100123, 41)
            assert record["text"] == "Latest deadline"
            assert record["date"] == "2026-10-15T08:00:00Z"
            assert record["edit_date"] == "2026-10-15T10:00:00Z"
            assert not runtime.done()
        finally:
            blocker.rollback()
            blocker.close()
            try:
                if not runtime.done():
                    await dispatcher.stop_polling()
                await asyncio.wait_for(runtime, timeout=5)
            finally:
                await dispatcher.storage.close()
                await bot.session.close()
        assert len(session.middleware) == 0
        assert {
            process.pid for process in multiprocessing.active_children()
        } == children_before

    asyncio.run(scenario())


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_collector_rejects_unbounded_or_nonpositive_shutdown_timeout(
    tmp_path, timeout
):
    with pytest.raises(ValueError, match="positive finite"):
        worker.CollectorProcess(tmp_path / "inbox.sqlite3", timeout)


@pytest.mark.parametrize(
    "commit_first", [False, True], ids=["before-commit", "after-commit"]
)
@pytest.mark.parametrize(
    "cancel_runtime", [False, True], ids=["stop", "cancel"]
)
def test_shutdown_does_not_wait_forever_for_database_save(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    commit_first: bool,
    cancel_runtime: bool,
) -> None:
    inbox_path = tmp_path / "inbox.sqlite3"
    db_path = tmp_path / "messages.sqlite3"
    started = tmp_path / "save-started"
    release = tmp_path / "release-save"
    monkeypatch.setenv("ACADEMIX_TELEGRAM_INBOX", str(inbox_path))
    monkeypatch.setenv("ACADEMIX_DB", str(db_path))
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "hanging_telegram_store")
    monkeypatch.setenv("ACADEMIX_DB_SOURCE", str(tmp_path))
    monkeypatch.setenv("ACADEMIX_TELEGRAM_COLLECTOR_STOP_TIMEOUT", "0.1")
    monkeypatch.setenv("TEST_SAVE_STARTED", str(started))
    monkeypatch.setenv("TEST_SAVE_RELEASE", str(release))
    monkeypatch.setenv("TEST_SAVE_COMMIT_FIRST", "1" if commit_first else "0")
    monkeypatch.syspath_prepend(str(tmp_path))
    (tmp_path / "hanging_telegram_store.py").write_text(
        "import os, time\nfrom pathlib import Path\n"
        "def save_messages(messages):\n"
        "    from academix.db import save_messages as save\n"
        "    commit_first = os.environ['TEST_SAVE_COMMIT_FIRST'] == '1'\n"
        "    if commit_first:\n"
        "        report = save(messages)\n"
        "    Path(os.environ['TEST_SAVE_STARTED']).touch()\n"
        "    while not Path(os.environ['TEST_SAVE_RELEASE']).exists():\n"
        "        time.sleep(0.01)\n"
        "    return report if commit_first else save(messages)\n",
        encoding="utf-8",
    )

    async def scenario():
        children_before = {
            process.pid for process in multiprocessing.active_children()
        }

        class TelegramSession(OfflineTelegramSession):
            async def get_updates(self, bot, method):
                if method.offset:
                    await asyncio.Event().wait()
                return [
                    types.Update.model_validate(
                        {
                            "update_id": 7,
                            "message": {
                                "message_id": 41,
                                "date": 1792051200,
                                "chat": {
                                    "id": -100123,
                                    "type": "supergroup",
                                    "title": "Study",
                                },
                                "text": "Durable message",
                            },
                        },
                        context={"bot": bot},
                    )
                ]

        session = TelegramSession()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        dispatcher = aiogram.Dispatcher()
        runtime = asyncio.create_task(receiver.run(bot, dispatcher))
        try:

            async def wait_for_save():
                while not started.exists():
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(wait_for_save(), timeout=10)
            if cancel_runtime:
                runtime.cancel()
            else:
                await asyncio.wait_for(dispatcher.stop_polling(), timeout=2)
            done, _ = await asyncio.wait({runtime}, timeout=2)
            assert (
                runtime in done
            ), "Shutdown is still waiting for a blocked database save"
            if cancel_runtime:
                with pytest.raises(asyncio.CancelledError):
                    await runtime
            else:
                with pytest.raises(RuntimeError, match="collector"):
                    await runtime
            assert len(session.middleware) == 0
            assert {
                process.pid for process in multiprocessing.active_children()
            } == children_before
            with sqlite3.connect(inbox_path) as connection:
                assert connection.execute(
                    "SELECT update_id FROM telegram_updates WHERE "
                    "processed_at_utc IS NULL"
                ).fetchall() == [(7,)]
            assert len(
                db_storage.Storage(db_path).get_messages(limit=None)
            ) == (1 if commit_first else 0)
        finally:
            # Also releases the pre-fix thread after a failed assertion.
            release.touch()
            if not runtime.done():
                with contextlib.suppress(RuntimeError):
                    await dispatcher.stop_polling()
            await asyncio.gather(runtime, return_exceptions=True)
            await dispatcher.storage.close()
            await bot.session.close()

        # A fresh worker replays the pending event, including the uncertain
        # commit-before-acknowledgement case, without creating a duplicate.
        monkeypatch.setenv("ACADEMIX_DB_MODULE", "academix.db")
        monkeypatch.delenv("ACADEMIX_DB_SOURCE", raising=False)
        session = TelegramSession()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        dispatcher = aiogram.Dispatcher()
        runtime = asyncio.create_task(receiver.run(bot, dispatcher))
        try:

            async def wait_for_recovery():
                while True:
                    with sqlite3.connect(inbox_path) as connection:
                        if (
                            connection.execute(
                                "SELECT processed_at_utc FROM "
                                "telegram_updates WHERE update_id = 7"
                            ).fetchone()[0]
                            is not None
                        ):
                            return
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(wait_for_recovery(), timeout=10)
            records = db_storage.Storage(db_path).get_messages(limit=None)
            assert len(records) == 1
            assert records[0]["text"] == "Durable message"
        finally:
            if not runtime.done():
                await dispatcher.stop_polling()
            await asyncio.wait_for(runtime, timeout=5)
            await dispatcher.storage.close()
            await bot.session.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "wait_for_poll", [False, True], ids=["startup", "polling-active"]
)
@pytest.mark.parametrize(
    "collector_returns", [False, True], ids=["exception", "unexpected-return"]
)
def test_collector_failure_stops_runtime_and_removes_capture(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    wait_for_poll: bool,
    collector_returns: bool,
) -> None:
    monkeypatch.setenv(
        "ACADEMIX_TELEGRAM_INBOX", str(tmp_path / "inbox.sqlite3")
    )
    polling_marker = tmp_path / "polling-started"
    monkeypatch.setenv(
        "TEST_COLLECTOR_RETURNS", "1" if collector_returns else "0"
    )
    if wait_for_poll:
        monkeypatch.setenv("TEST_COLLECTOR_WAIT_FOR_POLL", str(polling_marker))
    else:
        monkeypatch.delenv("TEST_COLLECTOR_WAIT_FOR_POLL", raising=False)
    monkeypatch.setattr(
        worker, "_collector_entry", telegram_worker_helpers.faulting_collector
    )
    secret = "private payload and secret token"

    async def scenario():
        polling_stopped = asyncio.Event()

        class TelegramSession(OfflineTelegramSession):
            async def get_updates(self, bot, method):
                polling_marker.touch()
                try:
                    await asyncio.Event().wait()
                finally:
                    polling_stopped.set()

        session = TelegramSession()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        dispatcher = aiogram.Dispatcher()
        runtime = asyncio.create_task(receiver.run(bot, dispatcher))
        try:
            done, _ = await asyncio.wait({runtime}, timeout=10)
            assert runtime in done, "Polling continued after collector failure"
            with pytest.raises(RuntimeError, match="collector") as error:
                await runtime
            assert secret not in str(error.value)
            assert len(session.middleware) == 0
            if polling_marker.exists():
                assert polling_stopped.is_set()
            assert "collector" in caplog.text.lower()
            assert secret not in caplog.text
        finally:
            if not runtime.done():
                await dispatcher.stop_polling()
            await asyncio.gather(runtime, return_exceptions=True)
            await dispatcher.storage.close()
            await bot.session.close()

    asyncio.run(scenario())


def test_failed_inbox_open_closes_partial_connection(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
):
    opened = []
    real_open = inbox.SqliteUpdateInbox.open

    def fail_after_open(self, **kwargs):
        real_open(self, **kwargs)
        opened.append(self)
        raise sqlite3.OperationalError("simulated initialization failure")

    monkeypatch.setattr(inbox.SqliteUpdateInbox, "open", fail_after_open)
    with pytest.raises(
        sqlite3.OperationalError, match="initialization failure"
    ):
        receiver._inbox(tmp_path / "inbox.sqlite3")
    assert len(opened) == 1
    with pytest.raises(RuntimeError, match="not open"):
        opened[0].get_state()


def test_runtime_cancellation_joins_collector_and_stops_polling(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "ACADEMIX_TELEGRAM_INBOX", str(tmp_path / "inbox.sqlite3")
    )
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "messages.sqlite3"))
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "academix.db")
    monkeypatch.delenv("ACADEMIX_DB_SOURCE", raising=False)
    children_before = {
        process.pid for process in multiprocessing.active_children()
    }

    async def scenario():
        polling_started = asyncio.Event()
        polling_stopped = asyncio.Event()

        class TelegramSession(OfflineTelegramSession):
            async def get_updates(self, bot, method):
                polling_started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    polling_stopped.set()

        session = TelegramSession()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        dispatcher = aiogram.Dispatcher()
        runtime = asyncio.create_task(receiver.run(bot, dispatcher))
        try:
            await asyncio.wait_for(polling_started.wait(), timeout=5)
            runtime.cancel()
            done, _ = await asyncio.wait({runtime}, timeout=5)
            assert runtime in done, "Runtime did not finish cancellation"
            with pytest.raises(asyncio.CancelledError):
                await runtime
            assert {
                process.pid for process in multiprocessing.active_children()
            } == children_before
            assert polling_stopped.is_set()
            assert len(session.middleware) == 0
        finally:
            if not runtime.done():
                await dispatcher.stop_polling()
            await asyncio.gather(runtime, return_exceptions=True)
            await dispatcher.storage.close()
            await bot.session.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "fail_first_write", [False, True], ids=["success", "inbox-failure"]
)
def test_runtime_commits_group_batch_before_confirming_updates(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    fail_first_write: bool,
) -> None:
    inbox_path = tmp_path / "inbox.sqlite3"
    database_path = tmp_path / "messages.sqlite3"
    monkeypatch.setenv("ACADEMIX_TELEGRAM_INBOX", str(inbox_path))
    monkeypatch.setenv("ACADEMIX_DB", str(database_path))
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "academix.db")
    monkeypatch.delenv("ACADEMIX_DB_SOURCE", raising=False)
    storage = db_storage.Storage(database_path)
    write_attempts = 0
    real_store_poll = inbox.SqliteUpdateInbox.store_poll

    def store_poll(self, *args, **kwargs):
        nonlocal write_attempts
        write_attempts += 1
        if fail_first_write and write_attempts == 1:
            raise sqlite3.OperationalError("simulated inbox write failure")
        return real_store_poll(self, *args, **kwargs)

    monkeypatch.setattr(inbox.SqliteUpdateInbox, "store_poll", store_poll)

    async def scenario() -> None:
        confirming_poll = asyncio.Event()

        class TelegramSession(OfflineTelegramSession):
            """Fakes the transport while aiogram owns the polling offset."""

            def __init__(self):
                super().__init__()
                self.offsets = []
                self.snapshots = []

            async def get_updates(self, bot, method):
                self.offsets.append(method.offset)
                # A separate connection sees only committed data. Take this
                # snapshot
                # when Telegram receives the request, before returning its
                # response.
                with sqlite3.connect(inbox_path) as connection:
                    self.snapshots.append(
                        (
                            connection.execute(
                                "SELECT update_id FROM telegram_updates ORDER "
                                "BY update_id"
                            ).fetchall(),
                            connection.execute(
                                "SELECT next_offset FROM "
                                "telegram_receiver_state"
                            ).fetchone()[0],
                        )
                    )
                if method.offset:
                    confirming_poll.set()
                    await asyncio.Event().wait()  # Cancelled by stop_polling().

                # Unconfirmed updates are returned again after a failed inbox
                # write.
                return [
                    types.Update.model_validate(
                        {
                            "update_id": update_id,
                            "message": {
                                "message_id": message_id,
                                "date": 1792051200,
                                "chat": {
                                    "id": -100123,
                                    "type": "supergroup",
                                    "title": "Study",
                                },
                                "from": {
                                    "id": 42,
                                    "is_bot": False,
                                    "first_name": "Student",
                                },
                                "text": f"Message {message_id}",
                            },
                        },
                        context={"bot": bot},
                    )
                    for update_id, message_id in [(7, 41), (8, 42)]
                ]

        session = TelegramSession()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        dispatcher = aiogram.Dispatcher()
        runtime = asyncio.create_task(receiver.run(bot, dispatcher))
        confirmation = asyncio.create_task(confirming_poll.wait())
        try:
            done, _ = await asyncio.wait(
                {runtime, confirmation},
                timeout=5,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if runtime in done:
                # Surface startup errors before reporting a timeout.
                await runtime
            assert (
                confirmation in done
            ), "Runtime did not reach a confirming poll"
            expected_offsets = (
                [None, None, 9] if fail_first_write else [None, 9]
            )
            assert session.offsets == expected_offsets
            # Failed writes leave both raw events and checkpoint unchanged.
            assert session.snapshots[:-1] == [([], 0)] * (
                len(expected_offsets) - 1
            )
            # The confirming request cannot precede the commit of either event.
            assert session.snapshots[-1] == ([(7,), (8,)], 9)
            assert write_attempts == (2 if fail_first_write else 1)

            async def wait_for_delivery():
                while True:
                    with sqlite3.connect(inbox_path) as connection:
                        pending = connection.execute(
                            "SELECT COUNT(*) FROM telegram_updates WHERE "
                            "processed_at_utc IS NULL"
                        ).fetchone()[0]
                    if pending == 0:
                        return
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(wait_for_delivery(), timeout=5)
            records = storage.get_messages(chat_id=-100123, limit=None)
            assert {row["message_id"]: row["text"] for row in records} == {
                41: "Message 41",
                42: "Message 42",
            }
            assert len(records) == 2
        finally:
            confirmation.cancel()
            await asyncio.gather(confirmation, return_exceptions=True)
            try:
                if not runtime.done():
                    await dispatcher.stop_polling()
                await asyncio.wait_for(runtime, timeout=5)
            finally:
                await dispatcher.storage.close()
                await bot.session.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "already_delivered", [False, True], ids=["pending", "delivered"]
)
def test_restart_replays_unconfirmed_updates_without_duplicates(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    already_delivered: bool,
) -> None:
    inbox_path = tmp_path / "inbox.sqlite3"
    database_path = tmp_path / "messages.sqlite3"
    monkeypatch.setenv("ACADEMIX_TELEGRAM_INBOX", str(inbox_path))
    monkeypatch.setenv("ACADEMIX_DB", str(database_path))
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "outage_telegram_store")
    monkeypatch.setenv("ACADEMIX_DB_SOURCE", str(tmp_path))
    monkeypatch.syspath_prepend(str(tmp_path))
    storage = db_storage.Storage(database_path)
    delivery_enabled = tmp_path / "database-enabled"
    monkeypatch.setenv("TEST_DB_ENABLED", str(delivery_enabled))
    if already_delivered:
        delivery_enabled.touch()
    (tmp_path / "outage_telegram_store.py").write_text(
        "import os, sqlite3\nfrom pathlib import Path\n"
        "def save_messages(messages):\n"
        "    if not Path(os.environ['TEST_DB_ENABLED']).exists():\n"
        "        raise sqlite3.OperationalError('simulated outage')\n"
        "    from academix.db import save_messages as save\n"
        "    return save(messages)\n",
        encoding="utf-8",
    )

    def inbox_rows():
        with sqlite3.connect(inbox_path) as connection:
            return connection.execute(
                "SELECT update_id, received_at_utc, processed_at_utc "
                "FROM telegram_updates ORDER BY update_id"
            ).fetchall()

    async def scenario() -> None:

        async def wait_until_processed(count):
            while True:
                rows = inbox_rows()
                if len(rows) == count and all(
                    row[2] is not None for row in rows
                ):
                    return
                await asyncio.sleep(0.01)

        class TelegramSession(OfflineTelegramSession):
            def __init__(self, restarted):
                super().__init__()
                self.restarted = restarted
                self.offsets = []
                self.confirmed = asyncio.Event()

            async def get_updates(self, bot, method):
                self.offsets.append(method.offset)
                if method.offset:
                    self.confirmed.set()
                    await asyncio.Event().wait()
                # Model Telegram's still-unconfirmed batch, plus a new event
                # on restart. The server state survives the local runtime.
                return [
                    types.Update.model_validate(
                        {
                            "update_id": update_id,
                            "message": {
                                "message_id": update_id + 34,
                                "date": 1792051200,
                                "chat": {
                                    "id": -100123,
                                    "type": "supergroup",
                                    "title": "Study",
                                },
                                "text": f"Message {update_id}",
                            },
                        },
                        context={"bot": bot},
                    )
                    for update_id in ([7, 8, 9] if self.restarted else [7, 8])
                ]

        async def execute(restarted):
            session = TelegramSession(restarted)
            bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
            dispatcher = aiogram.Dispatcher()
            stored = asyncio.Event()

            async def pause_after_capture(make_request, client, method):
                result = await make_request(client, method)
                if isinstance(method, methods.GetUpdates):
                    # This outer middleware runs AFTER run()'s capture commits,
                    # but BEFORE aiogram sees the response or advances offset.
                    stored.set()
                    await asyncio.Event().wait()
                return result

            if not restarted:
                session.middleware.register(pause_after_capture)
            runtime = asyncio.create_task(receiver.run(bot, dispatcher))
            milestone = asyncio.create_task(
                (session.confirmed if restarted else stored).wait()
            )
            try:
                done, _ = await asyncio.wait(
                    {runtime, milestone},
                    timeout=5,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if runtime in done:
                    await runtime
                assert (
                    milestone in done
                ), "Runtime did not reach restart test milestone"
                if restarted or already_delivered:
                    await asyncio.wait_for(
                        wait_until_processed(3 if restarted else 2), timeout=5
                    )
            finally:
                milestone.cancel()
                await asyncio.gather(milestone, return_exceptions=True)
                try:
                    if not runtime.done():
                        await dispatcher.stop_polling()
                    await asyncio.wait_for(runtime, timeout=5)
                finally:
                    await dispatcher.storage.close()
                    await bot.session.close()
            return session

        first = await execute(restarted=False)
        # No confirming request reached the fake server before shutdown.
        assert first.offsets == [None]
        before_restart = inbox_rows()
        assert [row[0] for row in before_restart] == [7, 8]
        assert all(
            (row[2] is not None) == already_delivered for row in before_restart
        )
        assert len(storage.get_messages(limit=None)) == (
            2 if already_delivered else 0
        )
        with sqlite3.connect(inbox_path) as connection:
            assert (
                connection.execute(
                    "SELECT next_offset FROM telegram_receiver_state"
                ).fetchone()[0]
                == 9
            )

        delivery_enabled.touch()
        # Fresh Bot/Dispatcher/session/collector, same durable files.
        second = await execute(restarted=True)
        assert second.offsets == [None, 10]
        after_restart = inbox_rows()
        assert [row[:2] for row in after_restart[:2]] == [
            row[:2] for row in before_restart
        ]
        if already_delivered:
            assert (
                after_restart[:2] == before_restart
            )  # Replays stay processed.
        assert [row[0] for row in after_restart] == [7, 8, 9]
        assert all(row[2] is not None for row in after_restart)
        records = storage.get_messages(chat_id=-100123, limit=None)
        assert len(records) == 3
        assert {row["message_id"]: row["text"] for row in records} == {
            41: "Message 7",
            42: "Message 8",
            43: "Message 9",
        }

    asyncio.run(scenario())
