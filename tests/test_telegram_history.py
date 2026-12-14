"""Tests the Telegram journal, delivery, and coverage."""

from __future__ import annotations

import asyncio
import contextlib
import json
import pathlib
import sqlite3
import sys

import aiogram
from aiogram import types
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))

from academix import db as main_db
from academix.telegram import coverage, delivery, health
from academix.telegram import inbox as telegram_inbox
from academix.telegram import journal, receiver
from tests import telegram_contract_store as endpoint
from tests import test_telegram_runtime

T0 = "2026-12-01T10:00:00Z"
T1 = "2026-12-01T11:00:00Z"
T2 = "2026-12-01T12:00:00Z"
CHAT = {"id": -100123, "type": "supergroup", "title": "Zeta"}


def raw(
    seq, received=T0, *, status=None, effective=T0, title="Zeta", edited=False
):
    chat = dict(CHAT, title=title)
    if status:
        kind = "my_chat_member"
        event = dict(
            chat=chat,
            date=int(journal.instant(effective).timestamp()),
            new_chat_member={"status": status},
        )
    else:
        kind = "edited_message" if edited else "message"
        event = dict(chat=chat, message_id=41, date=1796119200, text="Homework")
        if edited:
            event["edit_date"] = int(journal.instant(received).timestamp())
    return telegram_inbox.RawTelegramUpdate(
        seq, kind, {"update_id": seq, kind: event}, received
    )


def capture(inbox, *updates, at=None):
    inbox.store_poll(
        updates,
        next_offset=max(u.update_id for u in updates) + 1,
        succeeded_at_utc=at or updates[-1].received_at_utc,
    )


@pytest.fixture
def inbox(tmp_path):
    with contextlib.closing(
        telegram_inbox.SqliteUpdateInbox(tmp_path / "inbox.sqlite3")
    ) as value:
        value.open()
        yield value


def test_membership_rename_edit_rejoin_and_duplicate_preserve_history(inbox):
    capture(
        inbox,
        raw(700, status="member"),
        raw(701, T1, status="left", effective=T1),
    )
    first = inbox.journal.pending()
    assert first[0]["messages"] == []
    gap = first[1]["history_gaps"][0]
    assert gap["to_utc"] is None
    # Old explicit membership cannot reactivate the source or close its gap.
    capture(inbox, raw(702, T2, status="member", effective=T0))
    inbox.journal.pending()
    assert inbox.journal.sources()[0]["active"] is False
    assert inbox.journal.gaps()[0]["to_utc"] is None
    capture(inbox, raw(703, T2, edited=True, title="Alpha"))
    inbox.journal.pending()
    source = inbox.journal.sources()[0]
    assert source["active"] is False
    assert source["title"] == "Alpha"
    assert source["available_from_utc"] == T0
    capture(inbox, raw(704, T2, status="member", effective=T2, title="Alpha"))
    events = inbox.journal.pending()
    assert events[-1]["history_gaps"][0]["gap_id"] == gap["gap_id"]
    assert inbox.journal.gaps()[0]["to_utc"] == T2
    assert inbox.journal.sources()[0]["active"] is True
    capture(inbox, raw(701, T2, status="left", effective=T1))
    assert inbox.journal.pending() == events
    assert inbox.journal.sources()[0]["active"] is True


def test_initial_removal_has_unknown_start_and_restart_keeps_identity(tmp_path):
    path = tmp_path / "inbox.sqlite3"
    with contextlib.closing(telegram_inbox.SqliteUpdateInbox(path)) as inbox:
        inbox.open()
        capture(inbox, raw(9, status="left"))
        pending = inbox.journal.pending()
        assert inbox.journal.sources()[0]["available_from_utc"] is None
    with contextlib.closing(telegram_inbox.SqliteUpdateInbox(path)) as inbox:
        inbox.open()
        assert inbox.journal.pending() == pending
        assert inbox.journal.sources()[0]["active"] is False
        # update_id may restart at a smaller value; local sequence still grows.
        capture(inbox, raw(2, T1, status="member", effective=T1))
        events = inbox.journal.pending()
        assert events[-1]["event_seq"] > pending[-1]["event_seq"]
        assert inbox.journal.sources()[0]["available_from_utc"] == T1


def test_removal_and_rejoin_in_same_telegram_second_close_gap(inbox):
    capture(inbox, raw(7, status="left"), raw(8, status="member"))
    events = inbox.journal.pending()
    gap = inbox.journal.gaps()[0]
    assert gap["to_utc"] == "2026-12-01T10:00:00.000001Z"
    assert (
        events[0]["history_gaps"][0]["gap_id"]
        == events[1]["history_gaps"][0]["gap_id"]
    )


def test_outage_open_restarts_and_success_closes_same_gap(inbox):
    inbox.store_poll([], next_offset=0, succeeded_at_utc=T0)
    inbox.observe_outage(T1)
    assert inbox.journal.gaps() == []
    later = "2026-12-03T10:00:00Z"
    inbox.observe_outage(later)
    inbox.observe_outage(later)
    gap = inbox.journal.gaps()[0]
    assert gap["certainty"] == "possible"
    assert gap["chat_id"] is None
    assert gap["to_utc"] is None
    assert len(inbox.journal.pending()) == 1
    inbox.store_poll([], next_offset=0, succeeded_at_utc=later)
    assert inbox.journal.gaps()[0]["gap_id"] == gap["gap_id"]
    assert inbox.journal.gaps()[0]["to_utc"] == later
    assert len(inbox.journal.pending()) == 2
    inbox.store_poll([], next_offset=0, succeeded_at_utc=later)
    assert len(inbox.journal.pending()) == 2


def test_recovery_poll_detects_long_outage_without_monitor(inbox):
    inbox.store_poll([], next_offset=0, succeeded_at_utc=T0)
    inbox.store_poll([], next_offset=0, succeeded_at_utc="2026-12-03T10:00:00Z")
    assert len(inbox.journal.gaps()) == 1
    assert inbox.journal.gaps()[0]["to_utc"] == "2026-12-03T10:00:00Z"


def test_delivery_retry_after_remote_commit_is_immutable_and_receipted(
    inbox, tmp_path, monkeypatch
):
    monkeypatch.setenv(
        "TEST_TELEGRAM_EVENT_DB", str(tmp_path / "remote.sqlite3")
    )
    capture(inbox, raw(7))
    prepared = inbox.journal.pending()
    real_ack = journal.TelegramJournal.acknowledge

    def fail_ack(*args):
        raise OSError("local disk failed")

    monkeypatch.setattr(journal.TelegramJournal, "acknowledge", fail_ack)
    with pytest.raises(OSError):
        delivery.deliver_events(inbox, endpoint, now=T1)
    assert len(inbox.pending_updates()) == 1
    assert inbox.journal.snapshot(T1)["last_transfer_succeeded_at_utc"] is None
    monkeypatch.setattr(journal.TelegramJournal, "acknowledge", real_ack)
    monkeypatch.setattr(
        journal.normalize,
        "normalize_update",
        lambda _: pytest.fail("must not normalize retries"),
    )
    assert inbox.journal.pending() == prepared
    assert delivery.deliver_events(inbox, endpoint, now=T2) == 1
    assert inbox.pending_updates() == []
    snapshot = delivery.publish_snapshot(inbox, endpoint, now=T2)
    assert snapshot["pending_count"] == 0
    assert snapshot["last_transfer_succeeded_at_utc"] == T2
    assert (
        delivery.deliver_events(inbox, endpoint, now="2026-12-01T13:00:00Z")
        == 0
    )
    assert inbox.journal.snapshot(T2)["last_transfer_succeeded_at_utc"] == T2
    with sqlite3.connect(tmp_path / "remote.sqlite3") as db:
        assert db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1


@pytest.mark.parametrize(
    "response",
    [
        None,
        {},
        {"accepted_event_ids": [], "duplicate_event_ids": []},
        {
            "accepted_event_ids": [
                {"receiver_id": "wrong", "stream_id": "wrong", "event_seq": 1}
            ],
            "duplicate_event_ids": [],
        },
    ],
)
def test_bad_receipt_never_acknowledges(inbox, response):
    capture(inbox, raw(7))

    class Store:
        def apply_telegram_events(self, events):
            return response

        def save_receiver_snapshot(self, snapshot):
            pass

    with pytest.raises(delivery.AdapterContractError):
        delivery.deliver_events(inbox, Store(), now=T1)
    assert len(inbox.pending_updates()) == 1
    assert inbox.journal.snapshot(T1)["last_transfer_succeeded_at_utc"] is None


def test_database_failure_keeps_backlog_and_recovery_clears_error(
    inbox, tmp_path, monkeypatch
):
    monkeypatch.setenv(
        "TEST_TELEGRAM_EVENT_DB", str(tmp_path / "remote.sqlite3")
    )
    capture(inbox, raw(7))

    class Broken:
        def apply_telegram_events(self, events):
            raise OSError("SECRET MESSAGE")

        def save_receiver_snapshot(self, snapshot):
            pass

    with pytest.raises(OSError):
        delivery.deliver_events(inbox, Broken(), now=T1)
    snapshot = inbox.journal.snapshot(T1)
    assert snapshot["last_poll_succeeded_at_utc"] == T0
    assert snapshot["pending_count"] == 1
    assert snapshot["oldest_pending_received_at_utc"] == T0
    assert snapshot["last_error_code"] == "storage_unavailable"
    assert "SECRET" not in json.dumps(snapshot)
    delivery.deliver_events(inbox, endpoint, now=T2)
    assert inbox.journal.snapshot(T2)["last_error_code"] is None


def test_migration_exports_processed_membership_once_without_resetting_raw_ack(
    tmp_path,
):
    path = tmp_path / "old.sqlite3"
    with contextlib.closing(telegram_inbox.SqliteUpdateInbox(path)) as inbox:
        inbox.open()
        capture(inbox, raw(7, status="member"))
        inbox.mark_processed([7], T1)
    # Reproduce the schema before v1 existed, preserving legacy data.
    with sqlite3.connect(path) as db:
        for table in (
            "telegram_delivery_events",
            "telegram_delivery_identity",
            "telegram_source_state_v1",
            "telegram_gap_state_v1",
        ):
            db.execute(f"DROP TABLE {table}")
    with contextlib.closing(telegram_inbox.SqliteUpdateInbox(path)) as inbox:
        inbox.open()
        events = inbox.journal.pending()
        assert any(
            e["telegram_update_id"] == 7 and not e["messages"] for e in events
        )
        assert inbox.pending_updates() == []
        assert inbox.journal.gaps()[0]["reason"] == "migration_unknown"
    with contextlib.closing(telegram_inbox.SqliteUpdateInbox(path)) as inbox:
        inbox.open()
        assert inbox.journal.pending() == events


@pytest.mark.parametrize(
    "private", [False, True], ids=["empty", "private-only"]
)
def test_runtime_records_successful_poll_without_saving_private_payload(
    tmp_path, monkeypatch, private
):
    path = tmp_path / "inbox.sqlite3"
    monkeypatch.setenv("ACADEMIX_TELEGRAM_INBOX", str(path))
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "messages.sqlite3"))
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "academix.db")
    monkeypatch.setenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "legacy")

    async def scenario():
        captured = asyncio.Event()

        class Session(test_telegram_runtime.OfflineTelegramSession):
            calls = 0

            async def get_updates(self, bot, method):
                self.calls += 1
                if self.calls == 1:
                    if not private:
                        return []
                    return [
                        types.Update.model_validate(
                            {
                                "update_id": 7,
                                "message": {
                                    "message_id": 1,
                                    "date": 1796119200,
                                    "chat": {"id": 42, "type": "private"},
                                    "text": "PRIVATE SECRET",
                                },
                            },
                            context={"bot": bot},
                        )
                    ]
                with contextlib.closing(
                    telegram_inbox.SqliteUpdateInbox(path)
                ) as check:
                    check.open(rebuild_source_catalog=False)
                    assert check.get_state().last_success_utc is not None
                    assert check.pending_updates() == []
                    assert check.journal.pending() == []
                captured.set()
                await asyncio.Event().wait()

        bot = aiogram.Bot("123456:TEST_TOKEN", session=Session())
        dispatcher = aiogram.Dispatcher()
        task = asyncio.create_task(receiver.run(bot, dispatcher))
        try:
            await asyncio.wait_for(captured.wait(), 10)
        finally:
            with contextlib.suppress(RuntimeError):
                await dispatcher.stop_polling()
            await asyncio.wait_for(task, 10)
            await dispatcher.storage.close()
            await bot.session.close()

    asyncio.run(scenario())
    assert b"PRIVATE SECRET" not in path.read_bytes()


def test_runtime_v1_delivers_metadata_and_publishes_snapshot(
    tmp_path, monkeypatch
):
    path = tmp_path / "inbox.sqlite3"
    remote = tmp_path / "remote.sqlite3"
    monkeypatch.setenv("ACADEMIX_TELEGRAM_INBOX", str(path))
    monkeypatch.setenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "v1")
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "tests.telegram_contract_store")
    monkeypatch.setenv("TEST_TELEGRAM_EVENT_DB", str(remote))
    monkeypatch.delenv("ACADEMIX_DB_SOURCE", raising=False)

    async def scenario():
        delivered = asyncio.Event()

        class Session(test_telegram_runtime.OfflineTelegramSession):
            calls = 0

            async def get_updates(self, bot, method):
                self.calls += 1
                if self.calls == 1:
                    # Membership without messages must reach the main-DB
                    # adapter.
                    payload = raw(7, status="member").payload
                    payload["my_chat_member"]["from"] = {
                        "id": 42,
                        "is_bot": False,
                        "first_name": "Student",
                    }
                    payload["my_chat_member"]["old_chat_member"] = {
                        "status": "left",
                        "user": {
                            "id": 123456,
                            "is_bot": True,
                            "first_name": "Bot",
                        },
                    }
                    payload["my_chat_member"]["new_chat_member"]["user"] = {
                        "id": 123456,
                        "is_bot": True,
                        "first_name": "Bot",
                    }
                    return [
                        types.Update.model_validate(
                            payload, context={"bot": bot}
                        )
                    ]
                while True:
                    try:
                        with sqlite3.connect(remote) as db:
                            rows = db.execute(
                                "SELECT body FROM receipts"
                            ).fetchall()
                            snapshots = db.execute(
                                "SELECT body FROM snapshots ORDER BY seq DESC"
                            ).fetchall()
                        if (
                            rows
                            and snapshots
                            and json.loads(snapshots[0][0])["pending_count"]
                            == 0
                        ):
                            event = json.loads(rows[0][0])
                            assert (
                                event["source_patch"]["activity"]["active"]
                                is True
                            )
                            assert event["messages"] == []
                            delivered.set()
                            await asyncio.Event().wait()
                    except sqlite3.OperationalError:
                        pass
                    await asyncio.sleep(0.02)

        bot = aiogram.Bot("123456:TEST_TOKEN", session=Session())
        dispatcher = aiogram.Dispatcher()
        task = asyncio.create_task(receiver.run(bot, dispatcher))
        try:
            await asyncio.wait_for(delivered.wait(), 15)
        finally:
            with contextlib.suppress(RuntimeError):
                await dispatcher.stop_polling()
            await asyncio.wait_for(task, 10)
            await dispatcher.storage.close()
            await bot.session.close()

    asyncio.run(scenario())
    with contextlib.closing(telegram_inbox.SqliteUpdateInbox(path)) as inbox:
        inbox.open()
        assert inbox.pending_updates() == []
        assert inbox.journal.pending() == []


def test_v1_rejects_legacy_adapter_before_polling(tmp_path, monkeypatch):
    monkeypatch.setenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "v1")
    monkeypatch.setattr(receiver, "_database", lambda: object())
    monkeypatch.setenv(
        "ACADEMIX_TELEGRAM_INBOX", str(tmp_path / "inbox.sqlite3")
    )
    with pytest.raises(delivery.AdapterContractError, match="requires"):
        asyncio.run(receiver.run(None, None))
    assert not (tmp_path / "inbox.sqlite3").exists()


def evidence():
    return dict(
        chat_id=-100123,
        requested_from_utc=T0,
        requested_to_utc=T1,
        source=dict(
            chat_id=-100123,
            receiver_id="r",
            stream_id="s",
            active=True,
            available_from_utc=T0,
        ),
        gaps=[],
        receiver_snapshot=dict(
            receiver_id="r",
            stream_id="s",
            measured_at_utc=T1,
            last_poll_succeeded_at_utc=T1,
            pending_count=0,
            quarantined_count=0,
            last_error_code=None,
            sources=[
                dict(
                    chat_id=-100123,
                    pending_count=0,
                    oldest_pending_received_at_utc=None,
                    quarantined_count=0,
                )
            ],
        ),
    )


def test_empty_healthy_chat_and_historical_inactive_period_have_no_known_gaps():
    value = evidence()
    assert coverage.assess_coverage(value, T1)["status"] == "no_known_gaps"
    value["source"]["active"] = False
    result = coverage.assess_coverage(value, T1)
    assert result["status"] == "no_known_gaps"
    assert result["flags"] == ["source_inactive"]
    assert result["data_observed_at_utc"] == T1


@pytest.mark.parametrize(
    "problem",
    [
        "before_start",
        "possible_gap",
        "confirmed_gap",
        "pending",
        "other_chat_pending",
        "unassigned_pending",
        "stale",
        "missing",
        "future",
        "unknown_queue",
    ],
)
def test_coverage_flags_and_half_open_intervals(problem):
    value = evidence()
    expected = "unknown"
    if problem == "before_start":
        value["source"]["available_from_utc"] = T1
        expected = "incomplete"
    elif problem.endswith("gap"):
        value["gaps"] = [
            dict(
                chat_id=-100123,
                from_utc=T0,
                to_utc=T1,
                certainty=(
                    "confirmed" if problem == "confirmed_gap" else "possible"
                ),
            )
        ]
        expected = "incomplete"
    elif problem == "pending":
        value["receiver_snapshot"]["pending_count"] = 1
        value["receiver_snapshot"]["sources"][0].update(
            pending_count=1, oldest_pending_received_at_utc=T0
        )
    elif problem == "other_chat_pending":
        value["receiver_snapshot"]["pending_count"] = 1
        value["receiver_snapshot"]["sources"].append(
            dict(chat_id=-100456, pending_count=1, quarantined_count=0)
        )
        expected = "no_known_gaps"
    elif problem == "unassigned_pending":
        value["receiver_snapshot"]["pending_count"] = 1
    elif problem == "stale":
        value["receiver_snapshot"]["measured_at_utc"] = T0
    elif problem == "missing":
        value["receiver_snapshot"] = None
    elif problem == "future":
        value["requested_to_utc"] = T2
    elif problem == "unknown_queue":
        value["receiver_snapshot"]["sources"][0]["pending_count"] = None
    result = coverage.assess_coverage(value, T1)
    assert result["status"] == expected
    if problem == "pending":
        assert result["backlog_overdue"] is True
    if problem.endswith("gap"):
        value["gaps"][0]["from_utc"] = T1
        value["gaps"][0]["to_utc"] = T2
        assert coverage.assess_coverage(value, T1)["status"] == "no_known_gaps"


@pytest.mark.parametrize("threshold", [0, -1, float("nan"), float("inf")])
def test_invalid_coverage_thresholds(threshold):
    with pytest.raises(ValueError):
        coverage.CoveragePolicy(backlog_warn_after=threshold)


def test_invalid_update_between_valid_events_does_not_block_delivery(
    inbox, tmp_path, monkeypatch
):
    """Retains an invalid update while delivering its valid neighbors."""
    monkeypatch.setenv(
        "TEST_TELEGRAM_EVENT_DB", str(tmp_path / "remote.sqlite3")
    )
    bad = raw(701)
    bad.payload["message"]["date"] = "private text and token"
    capture(inbox, raw(700, status="member"), bad, raw(702))
    assert delivery.deliver_events(inbox, endpoint, now=T1) == 2
    snapshot = inbox.journal.snapshot(T1)
    assert snapshot["pending_count"] == 0
    assert snapshot["quarantined_count"] == 1


def test_real_adapter_quarantines_only_rejected_event_and_keeps_body(
    inbox, tmp_path, monkeypatch, capsys
):
    """Shows quarantine metadata and replays the same v1 envelope."""
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "main.sqlite3"))
    bad = raw(701, title="Private chat text")
    bad.payload["message"]["chat"]["username"] = "invalid private text"
    capture(inbox, raw(700, status="member"), bad, raw(702))
    original = inbox.journal.pending()[1]
    assert delivery.deliver_events(inbox, main_db, now=T1) == 2
    assert [row["message_id"] for row in main_db.get_messages()] == [41]
    snapshot = delivery.publish_snapshot(inbox, main_db, now=T1)
    assert snapshot["quarantined_count"] == 1
    assert snapshot["sources"][0]["quarantined_count"] == 1

    path = tmp_path / "inbox.sqlite3"
    args = ["health", "--inbox", str(path), "--mode", "v1"]
    monkeypatch.setattr(sys, "argv", args + ["--quarantine"])
    assert health.main() == 0
    output = capsys.readouterr().out
    observed = json.loads(output)
    assert observed["snapshot_seq"] == snapshot["snapshot_seq"]
    assert observed["pending_count"] == 0
    isolated, = observed["quarantined"]
    assert isolated["error_code"] == "invalid_event"
    assert isolated["update_id"] == 701
    assert "private text" not in output.lower()
    assert "Homework" not in output

    monkeypatch.setattr(
        sys, "argv", args + ["--retry", str(isolated["event_seq"])]
    )
    assert health.main() == 0
    assert inbox.journal.pending() == [original]
    # The original failure is still present, so replay isolates it again.
    assert delivery.deliver_events(inbox, main_db, now=T2) == 0
    assert inbox.journal.snapshot(T2)["quarantined_count"] == 1


def test_health_preserves_unknown_for_missing_inbox(
    tmp_path, monkeypatch, capsys
):
    """Reading a missing inbox reports unknown and never creates a file."""
    path = tmp_path / "absent.sqlite3"
    monkeypatch.setattr(sys, "argv", ["health", "--inbox", str(path)])
    assert health.main() == 2
    result = json.loads(capsys.readouterr().out)
    assert result["last_error_code"] == "inbox_unavailable"
    assert result["pending_count"] is None
    assert result["poll_stale"] is None
    assert not path.exists()


def test_collector_throttles_storage_errors_and_logs_recovery(
    inbox, tmp_path, monkeypatch, caplog, capsys
):
    """Keeps a failed batch pending and reports a safe recovery."""
    capture(inbox, raw(700))
    monkeypatch.setattr(receiver, "utc_now", lambda: journal.instant(T1))
    monkeypatch.setenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "v1")
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "main.sqlite3"))
    monkeypatch.delenv("ACADEMIX_DB_SOURCE", raising=False)
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "academix.db")
    apply_events = main_db.apply_telegram_events

    class Stop:
        attempts = 0

        def is_set(self):
            return self.attempts >= 3

        def wait(self, _timeout):
            self.attempts += 1
            if self.attempts == 1:
                result = inbox.journal.snapshot(T1)
                assert result["pending_count"] == 1
                assert result["last_transfer_succeeded_at_utc"] is None
                assert result["last_error_code"] == "storage_unavailable"
                assert result["quarantined_count"] == 0
                monkeypatch.setattr(sys, "argv", [
                    "health", "--mode", "v1", "--inbox",
                    str(tmp_path / "inbox.sqlite3"),
                ])
                assert health.main() == 0
                output = capsys.readouterr().out
                assert json.loads(output)["last_error_code"] == (
                    "storage_unavailable"
                )
                assert "token-secret" not in output
                assert "chat-content" not in output

    stop = Stop()

    def apply(events):
        if stop.attempts < 2:
            raise OSError("chat-content and token-secret")
        return apply_events(events)

    monkeypatch.setattr(main_db, "apply_telegram_events", apply)
    receiver._collect(tmp_path / "inbox.sqlite3", stop)
    assert caplog.text.count("Telegram failure: storage_unavailable") == 1
    assert "Telegram recovered: storage_unavailable; pending=0" in caplog.text
    assert "token-secret" not in caplog.text
    assert "chat-content" not in caplog.text
    assert inbox.journal.snapshot(T2)["last_error_code"] is None


def test_runtime_distinguishes_poll_and_inbox_failures(
    tmp_path, monkeypatch, caplog
):
    """Sanitizes polling errors and clears them after a captured empty poll."""
    path = tmp_path / "inbox.sqlite3"
    monkeypatch.setenv("ACADEMIX_TELEGRAM_INBOX", str(path))
    monkeypatch.setenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "v1")
    monkeypatch.setenv("ACADEMIX_DB_MODULE", "academix.db")
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "main.sqlite3"))
    monkeypatch.delenv("ACADEMIX_DB_SOURCE", raising=False)
    store_poll = receiver._store_poll
    observed = []

    def store(*args):
        if observed == ["telegram_unavailable"]:
            raise sqlite3.OperationalError("raw inbox-secret")
        return store_poll(*args)

    monkeypatch.setattr(receiver, "_store_poll", store)

    async def scenario():
        recovered = asyncio.Event()

        class Session(test_telegram_runtime.OfflineTelegramSession):
            calls = 0

            async def get_updates(self, bot, method):
                self.calls += 1
                if self.calls == 1:
                    raise OSError("raw polling-secret")
                with contextlib.closing(sqlite3.connect(path)) as connection:
                    value = journal.TelegramJournal(connection).health(T1)
                observed.append(value["last_error_code"])
                if self.calls >= 4:
                    assert value["last_poll_succeeded_at_utc"] is not None
                    recovered.set()
                    await asyncio.Event().wait()
                return []

        bot = aiogram.Bot("123456:TEST_TOKEN", session=Session())
        dispatcher = aiogram.Dispatcher()
        task = asyncio.create_task(receiver.run(bot, dispatcher))
        try:
            await asyncio.wait_for(recovered.wait(), 15)
        finally:
            with contextlib.suppress(RuntimeError):
                await dispatcher.stop_polling()
            await asyncio.wait_for(task, 10)
            await dispatcher.storage.close()
            await bot.session.close()

    asyncio.run(scenario())
    assert observed == ["telegram_unavailable", "inbox_unavailable", None]
    assert "Telegram recovered: inbox_unavailable; pending=0" in caplog.text
    assert "polling-secret" not in caplog.text
    assert "inbox-secret" not in caplog.text
