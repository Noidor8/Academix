"""Verifies historical main SQLite schemas and atomic startup recovery."""

from contextlib import closing
from pathlib import Path
import sqlite3

import pytest

from academix.db import models
from academix.db import queries
from academix.db import storage


# The original messages schema predates the catalog and preferences.
_MESSAGES = """
CREATE TABLE messages (
    chat_id INTEGER NOT NULL, chat_title TEXT, message_id INTEGER NOT NULL,
    date TEXT, author_id TEXT, author_name TEXT, reply_to_message_id INTEGER,
    text TEXT, is_pinned INTEGER NOT NULL DEFAULT 0, edit_date TEXT,
    attachment_name TEXT, raw_json TEXT, inserted_at TEXT NOT NULL,
    PRIMARY KEY (chat_id, message_id)
);
INSERT INTO messages
    (chat_id, chat_title, message_id, date, text, inserted_at)
VALUES
    (-100123, 'Исходный чат', 1, '2026-12-09T08:00:00Z', 'Вопрос',
     '2026-12-09T08:00:00Z');
INSERT INTO messages
    (chat_id, message_id, date, reply_to_message_id, text, edit_date,
     raw_json, inserted_at)
VALUES
    (-100123, 2, '2026-12-09T09:00:00Z', 1, 'До понедельника',
     '2026-12-09T10:00:00Z', '{"legacy": true}', '2026-12-09T09:00:00Z');
"""

_D1_CATALOG = """
CREATE TABLE course_sources (
    chat_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    available_from_utc TEXT NOT NULL,
    active INTEGER NOT NULL CHECK (active IN (0, 1))
);
INSERT INTO course_sources VALUES
    (-100123, 'Старый курс', '2026-12-09T08:00:00Z', 0);
CREATE TABLE user_preferences (
    user_id INTEGER PRIMARY KEY,
    chat_ids_json TEXT NOT NULL,
    summary_type TEXT NOT NULL
);
INSERT INTO user_preferences VALUES (7, '[-100123]', 'deadlines');
"""


def _create_database(path: Path, schema: str) -> None:
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript(schema)


def _database_contents(path: Path) -> list[str]:
    with closing(sqlite3.connect(path)) as conn:
        return list(conn.iterdump())


@pytest.mark.parametrize("with_catalog", [False, True])
def test_old_messages_survive_upgrade_and_restart(
    tmp_path: Path, with_catalog: bool,
) -> None:
    """Preserves original data through the first and subsequent starts."""
    path = tmp_path / "main.db"
    _create_database(path, _MESSAGES + (_D1_CATALOG if with_catalog else ""))
    for _ in range(2):
        store = storage.Storage(path)
        edited = store.get_message(-100123, 2)
        assert edited is not None
        assert edited["text"] == "До понедельника"
        assert edited["edit_date"] == "2026-12-09T10:00:00Z"
        parent = store.get_message(-100123, edited["reply_to_message_id"])
        assert parent is not None
        assert parent["text"] == "Вопрос"
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute(
                "SELECT raw_json FROM messages WHERE message_id = 2"
            ).fetchone() == ('{"legacy": true}',)
        if with_catalog:
            source, = store.get_sources([-100123])
            assert source["title"] == "Старый курс"
            assert source["available_from_utc"] == "2026-12-09T08:00:00Z"
            assert source["active"] is False
            assert store.get_user_preferences(7) == models.UserPreferences(
                chat_ids=(-100123,), summary_type="deadlines",
            )
        else:
            assert store.list_chats()[0]["chat_title"] == "Исходный чат"
            assert store.get_user_preferences(7) is None


def test_failed_catalog_copy_rolls_back_schema_and_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retries cleanly after a failure after renaming the original catalog."""
    path = tmp_path / "main.db"
    _create_database(path, _MESSAGES + _D1_CATALOG)
    before = _database_contents(path)

    with monkeypatch.context() as patch:
        patch.setattr(
            queries, "COURSE_SOURCES_SCHEMA",
            queries.COURSE_SOURCES_SCHEMA.replace("IN (0, 1)", "= 1"),
        )
        with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint"):
            storage.Storage(path)

    assert _database_contents(path) == before
    source, = storage.Storage(path).get_sources([-100123])
    assert source["active"] is False
