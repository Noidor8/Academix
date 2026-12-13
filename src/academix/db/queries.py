"""SQLite schema and queries for the main Academix database."""

from __future__ import annotations

from .models import FIELDS, KEY_FIELDS

COLUMNS = (*FIELDS, "raw_json", "inserted_at")  # полный список при вставке
UPDATABLE = tuple(c for c in COLUMNS if c not in (
    *KEY_FIELDS, "inserted_at"))  # колонки для обновления, если сообщение изменено

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    chat_id INTEGER NOT NULL, chat_title TEXT, message_id INTEGER NOT NULL,
    date TEXT, author_id TEXT, author_name TEXT, reply_to_message_id INTEGER, text TEXT,
    is_pinned INTEGER NOT NULL DEFAULT 0, edit_date TEXT, attachment_name TEXT,
    raw_json TEXT, inserted_at TEXT NOT NULL,
    PRIMARY KEY (chat_id, message_id));
CREATE INDEX IF NOT EXISTS idx_messages_chat_date ON messages (chat_id, date);
CREATE TABLE IF NOT EXISTS course_sources (
    chat_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    available_from_utc TEXT NOT NULL,
    active INTEGER NOT NULL CHECK (active IN (0, 1))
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
UPDATE_SQL = (f"UPDATE messages SET {', '.join(f'{c} = :{c}' for c in UPDATABLE)} "
              "WHERE chat_id = :chat_id AND message_id = :message_id "
              "AND (edit_date IS NULL OR :edit_date >= edit_date)")

SELECT_SQL = f"SELECT {', '.join(FIELDS)} FROM messages"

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
       COALESCE(source.title, (
           SELECT message.chat_title
           FROM messages AS message
           WHERE message.chat_id = chats.chat_id
             AND NULLIF(TRIM(message.chat_title), '') IS NOT NULL
           ORDER BY message.date DESC, message.message_id DESC
           LIMIT 1
       )) AS chat_title,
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
