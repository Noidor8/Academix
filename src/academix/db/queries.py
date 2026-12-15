"""SQLite schema and queries for the main Academix database."""

from __future__ import annotations

from .models import FIELDS, KEY_FIELDS

COLUMNS = (*FIELDS, "raw_json", "inserted_at")  # полный список при вставке
UPDATABLE = tuple(c for c in COLUMNS if c not in (
    *KEY_FIELDS, "inserted_at"))  # колонки для обновления, если сообщение изменено

COURSE_SOURCES_SCHEMA = """
CREATE TABLE IF NOT EXISTS course_sources (
    chat_id INTEGER PRIMARY KEY,
    receiver_id TEXT, stream_id TEXT,
    title TEXT, title_seq INTEGER,
    active INTEGER CHECK (active IN (0, 1)),
    activity_evidence TEXT NOT NULL DEFAULT 'unknown',
    activity_effective_at_utc TEXT, activity_seq INTEGER,
    available_from_utc TEXT,
    public_username TEXT, username_seq INTEGER
);
"""

_SUMMARY_INPUT_FIELDS = (
    "date", "text", "author_id", "author_name", "reply_to_message_id",
)

_SUMMARY_INPUT_CHANGED = " OR ".join(
    f"NEW.{field} IS NOT OLD.{field}" for field in _SUMMARY_INPUT_FIELDS
)

_SUMMARY_CACHE_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS summary_revisions (
    chat_id INTEGER PRIMARY KEY,
    revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS summary_cache (
    chat_id INTEGER NOT NULL,
    request_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    result_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    PRIMARY KEY (chat_id, request_key)
);
CREATE TRIGGER IF NOT EXISTS summary_revision_after_insert
AFTER INSERT ON messages
BEGIN
    INSERT INTO summary_revisions VALUES (NEW.chat_id, 1)
    ON CONFLICT (chat_id) DO UPDATE SET revision = revision + 1;
END;
CREATE TRIGGER IF NOT EXISTS summary_revision_after_update
AFTER UPDATE ON messages
WHEN {_SUMMARY_INPUT_CHANGED}
BEGIN
    INSERT INTO summary_revisions VALUES (NEW.chat_id, 1)
    ON CONFLICT (chat_id) DO UPDATE SET revision = revision + 1;
END;
CREATE TRIGGER IF NOT EXISTS summary_revision_after_delete
AFTER DELETE ON messages
BEGIN
    INSERT INTO summary_revisions VALUES (OLD.chat_id, 1)
    ON CONFLICT (chat_id) DO UPDATE SET revision = revision + 1;
END;
"""

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS messages (
    chat_id INTEGER NOT NULL, chat_title TEXT, message_id INTEGER NOT NULL,
    date TEXT, author_id TEXT, author_name TEXT, reply_to_message_id INTEGER, text TEXT,
    is_pinned INTEGER NOT NULL DEFAULT 0, edit_date TEXT, attachment_name TEXT,
    raw_json TEXT, inserted_at TEXT NOT NULL,
    PRIMARY KEY (chat_id, message_id));
CREATE INDEX IF NOT EXISTS idx_messages_chat_date ON messages (chat_id, date);
{_SUMMARY_CACHE_SCHEMA}
{COURSE_SOURCES_SCHEMA}
CREATE TABLE IF NOT EXISTS telegram_streams (
    receiver_id TEXT PRIMARY KEY, stream_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS telegram_retired_streams (
    receiver_id TEXT, stream_id TEXT, PRIMARY KEY (receiver_id, stream_id)
);
CREATE TABLE IF NOT EXISTS telegram_receipts (
    receiver_id TEXT, stream_id TEXT, event_seq INTEGER, digest TEXT NOT NULL,
    PRIMARY KEY (receiver_id, stream_id, event_seq)
);
CREATE TABLE IF NOT EXISTS telegram_gaps (
    receiver_id TEXT, gap_id TEXT, stream_id TEXT, event_seq INTEGER,
    body TEXT NOT NULL, PRIMARY KEY (receiver_id, gap_id)
);
CREATE TABLE IF NOT EXISTS telegram_health (
    receiver_id TEXT PRIMARY KEY, snapshot_seq INTEGER, body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS user_preferences (
    user_id INTEGER PRIMARY KEY,
    chat_ids_json TEXT NOT NULL,
    summary_type TEXT NOT NULL
);
"""

INSERT_SQL = (f"INSERT OR IGNORE INTO messages ({', '.join(COLUMNS)}) "
              f"VALUES ({', '.join(':' + c for c in COLUMNS)})")

# чтобы старая запись в случае ошибки БД не перезатерла новую
UPDATE_BY_KEY_SQL = (
    f"UPDATE messages SET {', '.join(f'{c} = :{c}' for c in UPDATABLE)} "
    "WHERE chat_id = :chat_id AND message_id = :message_id"
)
UPDATE_SQL = (
    UPDATE_BY_KEY_SQL + " AND (edit_date IS NULL OR "
    "utc_sort_key(:edit_date) >= utc_sort_key(edit_date))"
)

SELECT_SQL = f"SELECT {', '.join(FIELDS)} FROM messages"

MESSAGE_BY_KEY_SQL = SELECT_SQL + " WHERE chat_id = ? AND message_id = ?"

MESSAGES_IN_WINDOW_SQL = f"""
SELECT {', '.join(FIELDS)}, utc_sort_key(date) AS utc_date
FROM messages
WHERE chat_id = ? AND utc_date >= ? AND utc_date < ?
ORDER BY utc_date DESC, message_id DESC
LIMIT ?
"""

# Части запроса get_messages, условие подключается, только если фильтр задан.
FILTER_SQL = {
    "chat_id": "chat_id = ?",
    "author_id": "author_id = ?",
    "since": "date >= ?",
    "until": "date <= ?",
}

ORDER_LIMIT_SQL = " ORDER BY date DESC, message_id DESC LIMIT ?"

CHATS_SQL = """
WITH message_stats AS (
    SELECT chat_id, COUNT(*) AS n_messages,
           MIN(date) AS first_date, MAX(date) AS last_date
    FROM messages GROUP BY chat_id
),
chat_ids AS (
    SELECT chat_id FROM course_sources
    UNION
    SELECT chat_id FROM message_stats
)
SELECT chats.chat_id,
       CASE WHEN source.chat_id IS NULL THEN (
           SELECT message.chat_title
           FROM messages AS message
           WHERE message.chat_id = chats.chat_id
             AND NULLIF(TRIM(message.chat_title), '') IS NOT NULL
           ORDER BY message.date DESC, message.message_id DESC
           LIMIT 1
       ) ELSE source.title END AS chat_title,
       COALESCE(stats.n_messages, 0) AS n_messages,
       stats.first_date, stats.last_date,
       source.active, source.available_from_utc
FROM chat_ids AS chats
LEFT JOIN course_sources AS source USING (chat_id)
LEFT JOIN message_stats AS stats USING (chat_id)
ORDER BY stats.last_date DESC, chats.chat_id
"""

UPSERT_SOURCE_SQL = """
INSERT INTO course_sources (chat_id, title, available_from_utc, active)
VALUES (?, ?, ?, ?)
ON CONFLICT (chat_id) DO UPDATE SET
    title = excluded.title,
    available_from_utc = excluded.available_from_utc,
    active = excluded.active
WHERE course_sources.receiver_id IS NULL
"""

SAVE_PREFERENCES_SQL = """
INSERT INTO user_preferences (user_id, chat_ids_json, summary_type)
VALUES (?, ?, ?)
ON CONFLICT (user_id) DO UPDATE SET
    chat_ids_json = excluded.chat_ids_json,
    summary_type = excluded.summary_type
"""

GET_PREFERENCES_SQL = """
SELECT chat_ids_json, summary_type FROM user_preferences WHERE user_id = ?
"""
