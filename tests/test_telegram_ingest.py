"""Verifies the D1 storage adapter's Telegram v1 delivery guarantees."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from academix import db
from academix.db.storage import Storage

RECEIVER = "telegram-main"
STREAM = "00000000-0000-4000-8000-000000000001"
NEXT_STREAM = "00000000-0000-4000-8000-000000000002"
CHAT = -100123
EARLY = "2026-12-09T08:00:00Z"
LATE = "2026-12-09T09:00:00Z"


def event(seq: int, stream: str = STREAM, **patch) -> dict:
    """Makes a normalized update with a source patch."""
    return dict(schema_version=1, receiver_id=RECEIVER, stream_id=stream,
                event_seq=seq, telegram_update_id=seq, received_at_utc=LATE,
                messages=[], source_patch=dict(chat_id=CHAT, **patch),
                history_gaps=[])


def membership(active: bool, timestamp: str) -> dict:
    """Makes explicit evidence of bot membership."""
    return dict(active=active, evidence="membership", effective_at_utc=timestamp)


def test_partial_patch_and_repeated_delivery(tmp_path, monkeypatch):
    """Late addition and repeated delivery preserve known removal."""
    monkeypatch.setenv("ACADEMIX_DB", str(tmp_path / "main.db"))
    deletion = event(2, activity=membership(False, LATE))
    db.apply_telegram_events([deletion])
    source, = db.get_sources([CHAT])
    assert source["active"] is False
    assert source["title"] is None
    assert source["available_from_utc"] is None
    rename = event(50, title="Алгоритмы")
    old_add = event(42, title="Старое название",
                    activity=membership(True, EARLY))
    report = db.apply_telegram_events([rename, old_add, old_add])
    assert len(report["accepted_event_ids"]) == 2
    assert not report["duplicate_event_ids"]
    assert db.get_sources([CHAT])[0]["active"] is False
    assert db.get_sources([CHAT])[0]["title"] == "Алгоритмы"
    assert db.apply_telegram_events([old_add])["duplicate_event_ids"] == [
        report["accepted_event_ids"][1],
    ]


def test_conflict_rolls_back_first_stream_registration(tmp_path):
    """A later key conflict undoes earlier writes in the same batch."""
    store = Storage(tmp_path / "main.db")
    with pytest.raises(db.TelegramIngestError, match="event_conflict"):
        store.apply_telegram_events([
            event(1, title="Первое"), event(1, title="Другое"),
        ])
    assert store.get_sources([CHAT]) == []
    report = store.apply_telegram_events([event(1, NEXT_STREAM, title="Новое")])
    assert len(report["accepted_event_ids"]) == 1


def test_explicit_stream_switch_resets_field_versions(tmp_path):
    """Sequence numbers from a retired stream cannot affect the new stream."""
    store = Storage(tmp_path / "main.db")
    store.apply_telegram_events([event(42, title="Старое")])
    with pytest.raises(db.TelegramIngestError, match="stream_conflict"):
        store.apply_telegram_events([event(1, NEXT_STREAM, title="Новое")])
    store.switch_receiver_stream(RECEIVER, STREAM, NEXT_STREAM)
    store.apply_telegram_events([event(1, NEXT_STREAM, title="Новое")])
    assert store.get_sources([CHAT])[0]["title"] == "Новое"
    with pytest.raises(db.TelegramIngestError, match="stream_conflict"):
        store.apply_telegram_events([event(43, title="Старое")])


def test_migration_preserves_existing_d1_source(tmp_path):
    """Migrates the original non-null catalog without losing course data."""
    import sqlite3

    path = tmp_path / "main.db"
    conn = sqlite3.connect(path)
    try:
        conn.executescript(
            """CREATE TABLE course_sources (
                chat_id INTEGER PRIMARY KEY, title TEXT NOT NULL,
                available_from_utc TEXT NOT NULL, active INTEGER NOT NULL
            );
            INSERT INTO course_sources VALUES
                (-100123, 'Старый курс', '2026-12-09T08:00:00Z', 1);
            """
        )
    finally:
        conn.close()
    store = Storage(path)
    assert store.list_chats()[0]["chat_title"] == "Старый курс"
    store.apply_telegram_events([event(1, activity=membership(False, LATE))])
    source, = Storage(path).get_sources([CHAT])
    assert source["title"] == "Старый курс"
    assert source["available_from_utc"] == EARLY
    assert source["active"] is False


def test_gap_and_health_keep_latest_version(tmp_path):
    """Reads closed intervals and the newest health snapshot in coverage."""
    store = Storage(tmp_path / "main.db")
    store.apply_telegram_events([event(1, title="Алгоритмы")])
    gap = dict(gap_id="00000000-0000-4000-8000-000000000003",
               chat_id=CHAT, from_utc=EARLY, to_utc=None,
               detected_at_utc=EARLY, reason="bot_absent", certainty="possible")
    opened = event(2)
    opened.update(telegram_update_id=None, source_patch=None, history_gaps=[gap])
    closed = dict(opened, event_seq=3, history_gaps=[dict(gap, to_utc=LATE)])
    store.apply_telegram_events([closed, opened])

    health = dict(schema_version=1, receiver_id=RECEIVER, stream_id=STREAM,
                  snapshot_seq=2, measured_at_utc=LATE,
                  last_poll_succeeded_at_utc=LATE,
                  last_transfer_succeeded_at_utc=LATE, pending_count=0,
                  oldest_pending_received_at_utc=None, quarantined_count=0,
                  last_error_code=None, error_since_utc=None, sources=[])
    store.save_receiver_snapshot(health)
    store.save_receiver_snapshot(dict(health, snapshot_seq=1))
    store = Storage(store.path)
    replay = store.apply_telegram_events([closed, opened])
    assert not replay["accepted_event_ids"]
    assert len(replay["duplicate_event_ids"]) == 2
    with pytest.raises(db.TelegramIngestError, match="stream_conflict"):
        store.apply_telegram_events([event(1, NEXT_STREAM, title="Другой")])
    coverage = store.get_source_coverage(CHAT, EARLY, LATE)
    assert coverage["gaps"] == closed["history_gaps"]
    assert coverage["receiver_snapshot"] == health
    assert not store.get_source_coverage(
        CHAT, LATE, "2026-12-09T10:00:00Z"
    )["gaps"]
