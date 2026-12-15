"""SQLite storage for Academix messages and course settings."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

from academix.db import generation_limits
from academix.db import models
from academix.db import normalize
from academix.db import queries
from academix.db import requests
from academix.db import summary_work
from academix.db import telegram_ingest
from academix.telegram import contracts

from .models import SaveReport
from .normalize import normalize_message, to_iso_utc
from .queries import (
    FILTER_SQL, INSERT_SQL, ORDER_LIMIT_SQL, SCHEMA, SELECT_SQL, UPDATE_SQL)

log = logging.getLogger(__name__)  # кривые данные сохранить в логи

PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_DB_PATH = PROJECT_ROOT / ".local" / "academix.db" # .local/ в .gitignore проекта

_SUMMARY_TYPES = frozenset(
    {"assignments", "deadlines", "announcements", "full"}
)


def _messages_in_window(
    conn: sqlite3.Connection, chat_id: int, start: datetime, end: datetime,
    limit: int,
) -> list[sqlite3.Row]:
    return conn.execute(queries.MESSAGES_IN_WINDOW_SQL, (
        chat_id,
        normalize.to_iso_utc(start, timespec="microseconds"),
        normalize.to_iso_utc(end, timespec="microseconds"),
        limit,
    )).fetchall()


def _with_reply_parents(
    conn: sqlite3.Connection, rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Attaches same-chat parents from the same SQLite snapshot."""
    keys = list(dict.fromkeys(
        (row["chat_id"], row["reply_to_message_id"])
        for row in rows if row["reply_to_message_id"] is not None
    ))
    parents = {}
    for offset in range(0, len(keys), 200):
        batch = keys[offset:offset + 200]
        placeholders = ", ".join("(?, ?)" for _ in batch)
        parameters = [value for key in batch for value in key]
        for parent in conn.execute(
            f"WITH keys(chat_id, message_id) AS (VALUES {placeholders}) "
            "SELECT messages.* FROM keys JOIN messages "
            "USING (chat_id, message_id)",
            parameters,
        ):
            parents[parent["chat_id"], parent["message_id"]] = dict(parent)
    for row in rows:
        key = (row["chat_id"], row["reply_to_message_id"])
        if key in parents:
            row["reply_parent"] = parents[key]
    return rows


class Storage:
    """Один файл SQLite; все обращения к базе проходят через этот класс."""

    def __init__(self, path: str | os.PathLike[str] | None = None) -> None:
        self.path = Path(
            path or os.environ.get("ACADEMIX_DB", DEFAULT_DB_PATH))
        self.init_db()
        self.generation_limits = generation_limits.GenerationLimits(
            self._connect
        )
        self.requests = requests.RequestStore(self._connect)
        self.summary_work = summary_work.SummaryWorkStore(self._connect)

    def init_db(self) -> None:
        """Creates or upgrades the main SQLite schema in one transaction."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            # executescript can commit an existing transaction before running.
            conn.executescript(
                "BEGIN IMMEDIATE;\n" + SCHEMA + requests.SCHEMA
                + summary_work.SCHEMA + generation_limits.SCHEMA
            )
            requests.upgrade_schema(conn)
            summary_work.upgrade_schema(conn)
            columns = conn.execute("PRAGMA table_info(course_sources)")
            if not any(row["name"] == "receiver_id" for row in columns):
                conn.execute(
                    "ALTER TABLE course_sources RENAME TO old_course_sources"
                )
                conn.execute(queries.COURSE_SOURCES_SCHEMA)
                conn.execute(
                    "INSERT INTO course_sources "
                    "(chat_id, title, available_from_utc, active) "
                    "SELECT chat_id, title, available_from_utc, active "
                    "FROM old_course_sources"
                )
                conn.execute("DROP TABLE old_course_sources")

    @contextmanager
    def _telegram_transaction(
        self, *, write: bool = True
    ) -> Iterator[sqlite3.Connection]:
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield conn
        except sqlite3.Error:
            raise telegram_ingest.TelegramIngestError(
                "storage_unavailable"
            ) from None

    def apply_telegram_events(
        self, events: Sequence[Mapping[str, Any]]
    ) -> dict[str, Any]:
        """Applies and acknowledges a Telegram delivery batch atomically."""
        with self._telegram_transaction() as conn:
            return telegram_ingest.apply_events(conn, events)

    def switch_receiver_stream(
        self, receiver_id: str, expected_stream_id: str, new_stream_id: str
    ) -> None:
        """Switches a receiver to a new inbox stream by explicit request."""
        with self._telegram_transaction() as conn:
            telegram_ingest.switch_stream(
                conn, receiver_id, expected_stream_id, new_stream_id
            )

    def save_receiver_snapshot(self, snapshot: Mapping[str, Any]) -> None:
        """Stores the latest health snapshot for the registered stream."""
        with self._telegram_transaction() as conn:
            telegram_ingest.save_snapshot(conn, snapshot)

    def get_sources(self, chat_ids: Sequence[int]) -> list[dict[str, Any]]:
        """Reads the requested known sources for internal consumers."""
        with self._telegram_transaction(write=False) as conn:
            sources = []
            for chat_id in dict.fromkeys(chat_ids):
                source = telegram_ingest.read_source(conn, chat_id)
                if source is not None:
                    sources.append(source)
            return sources

    def get_source_coverage(
        self, chat_id: int, from_utc: str, to_utc: str
    ) -> dict[str, Any]:
        """Reads source metadata, overlapping gaps, and receiver health."""
        with self._telegram_transaction(write=False) as conn:
            return telegram_ingest.read_coverage(conn, chat_id, from_utc, to_utc)

    def save_messages(self, messages: Iterable[dict[str, Any]]) -> SaveReport:
        """Upsert по ключу (chat_id, message_id): новое вставляем, старое обновляем."""
        report, now = SaveReport(), to_iso_utc(datetime.now(timezone.utc))
        with self._connect() as conn:
            for message in messages:
                row = normalize_message(message)
                if row is None:
                    log.warning(
                        "Пропущено сообщение без chat_id/message_id: %r",
                        message)
                    report.skipped += 1
                    report.skipped_messages.append(message)
                elif conn.execute(INSERT_SQL,
                                  {**row, "inserted_at": now}).rowcount:
                    # значения встанут сразу в заглушки как данные, есть защита от f''
                    report.inserted += 1
                else:
                    report.updated += conn.execute(UPDATE_SQL, row).rowcount  # 0, если пришла старая версия
        return report

    def get_messages(self, chat_id: int | None = None, since: Any = None, until: Any = None,
                     author_id: str | int | None = None,
                     limit: int | None = 50) -> list[dict[str, Any]]:
        values = {
            "chat_id": chat_id,
            "author_id": None if author_id is None else str(author_id),
            "since": to_iso_utc(since),
            "until": to_iso_utc(until),
        }
        active = {name: value for name, value in values.items() if value is not None}
        where = f" WHERE {' AND '.join(FILTER_SQL[name] for name in active)}" if active else ""
        # список пар (часть SQL, значение)
        params = [*active.values(), -1 if limit is None else limit]  # -1 = без лимита
        with self._connect() as conn:
            # сообщения берутся от новых к старым, вторичная сортировка для односекундных по id
            return [dict(r) for r in conn.execute(SELECT_SQL + where + ORDER_LIMIT_SQL, params)]

    def get_messages_in_window(
        self,
        chat_ids: Sequence[int],
        start_utc: str,
        end_utc: str,
        *,
        limit_per_chat: int | None = None,
        include_reply_parents: bool = False,
    ) -> list[dict[str, Any]]:
        """Reads messages in [start_utc, end_utc) from authorized chats.

        Args:
            chat_ids: Chat IDs already authorized by the caller.
            start_utc: Inclusive ISO timestamp with an explicit UTC offset.
            end_utc: Exclusive ISO timestamp with an explicit UTC offset.
            limit_per_chat: Maximum newest messages per chat, or no limit.

        Returns:
            Message dictionaries sorted by timestamp, message ID, and chat ID,
            all descending. Rows without a readable timestamp are omitted.

        Raises:
            ValueError: A boundary is invalid or non-UTC, the window is
                reversed, or the limit is negative.
        """
        if not chat_ids:
            return []
        start = datetime.fromisoformat(start_utc)
        end = datetime.fromisoformat(end_utc)
        if any(moment.utcoffset() != timezone.utc.utcoffset(moment)
               for moment in (start, end)):
            raise ValueError("Window boundaries must have a UTC offset")
        if start > end:
            raise ValueError("Window start must not follow its end")
        if limit_per_chat is not None and limit_per_chat < 0:
            raise ValueError("The per-chat limit must be non-negative")

        limit = -1 if limit_per_chat is None else limit_per_chat
        rows: list[sqlite3.Row] = []
        with self._connect() as conn:
            conn.execute("BEGIN")
            for chat_id in dict.fromkeys(chat_ids):
                rows.extend(_messages_in_window(conn, chat_id, start, end, limit))
            rows.sort(
                key=lambda row: (
                    row["utc_date"], row["message_id"], row["chat_id"]
                ),
                reverse=True,
            )
            messages = [{field: row[field] for field in models.FIELDS}
                        for row in rows]
            if include_reply_parents:
                _with_reply_parents(conn, messages)
            return messages

    def read_summary_input(
        self, chat_id: int, start: datetime, end: datetime, request_key: str,
        *, limit: int = -1,
    ) -> tuple[int, list[dict[str, Any]], dict[str, Any] | None]:
        """Reads the revision and a cache hit or its message snapshot.

        The caller authorizes the chat and supplies an aware half-open period.
        The request key must identify the period and summary configuration.
        """
        with self._connect() as conn:
            conn.execute("BEGIN")
            revision = summary_work.current_revision(conn, chat_id)
            cached = summary_work.read_cache(conn, chat_id, request_key, revision)
            if cached is not None:
                return revision, [], cached
            rows = _messages_in_window(conn, chat_id, start, end, limit)
            messages = [{field: row[field] for field in models.FIELDS}
                        for row in rows]
            return revision, _with_reply_parents(conn, messages), None

    def publish_summary(
        self, chat_id: int, request_key: str, revision: int,
        result: Mapping[str, Any],
    ) -> bool:
        """Stores a summary if its input is current and has no cached result."""
        encoded = json.dumps(dict(result), ensure_ascii=False)
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return summary_work.publish_cache(
                conn, chat_id, request_key, revision, encoded,
            )

    def get_message(self, chat_id: int, message_id: int) -> dict[str, Any] | None:
        """Reads one message from an authorized chat, or None if absent."""
        with self._connect() as conn:
            row = conn.execute(
                queries.MESSAGE_BY_KEY_SQL, (chat_id, message_id)
            ).fetchone()
        return None if row is None else dict(row)

    def list_chats(self) -> list[dict[str, Any]]:
        """Returns the internal course catalog with message counts and dates.

        For chats known only from messages, active and available_from_utc
        are None. Callers must check access before showing a chat to a user.
        """
        with self._connect() as conn:
            chats = [dict(row) for row in conn.execute(queries.CHATS_SQL)]
        for chat in chats:
            if chat["active"] is not None:
                chat["active"] = bool(chat["active"])
        return chats

    def upsert_source(self, source: contracts.SourceRegistrationV1) -> None:
        """Stores the current source snapshot supplied by Telegram."""
        with self._connect() as conn:
            conn.execute(
                queries.UPSERT_SOURCE_SQL,
                (source.chat_id, source.title, source.available_from_utc,
                 source.active),
            )

    def save_user_preferences(
        self, user_id: int, preferences: models.UserPreferences
    ) -> None:
        """Atomically replaces a user's course selection and summary type.

        Raises:
            ValueError: The summary type is unsupported.
        """
        if preferences.summary_type not in _SUMMARY_TYPES:
            raise ValueError(
                f"Unknown summary type: {preferences.summary_type!r}"
            )
        chat_ids = list(dict.fromkeys(preferences.chat_ids))
        with self._connect() as conn:
            conn.execute(
                queries.SAVE_PREFERENCES_SQL,
                (user_id, json.dumps(chat_ids), preferences.summary_type),
            )

    def get_user_preferences(
        self, user_id: int
    ) -> models.UserPreferences | None:
        """Returns the stored selection, or None before the first save."""
        with self._connect() as conn:
            row = conn.execute(queries.GET_PREFERENCES_SQL, (user_id,)).fetchone()
        if row is None:
            return None
        return models.UserPreferences(
            chat_ids=tuple(json.loads(row["chat_ids_json"])),
            summary_type=row["summary_type"],
        )

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        """Приватный контекстный менеджер для нашей базы данных"""
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        # Требуется, чтобы база данных, отдавая информацию, упаковал всё не
        # в кортеж с потери полей и их названий, а в единый словарь
        # для каждой найденной строки упаковывать в Row, который помнит имена колонок
        try:
            conn.create_function(
                "utc_sort_key", 1, normalize.utc_sort_key, deterministic=True
            )
            yield conn #Всё, что до, вход в блок with, а все после – выход
            conn.commit()
        except sqlite3.Error:
            log.exception("Ошибка базы данных %s", self.path)
            raise
        finally:
            conn.close()


# Обёртки для `from db import ...`, Чтобы внешний пользователь не обращался напрямую к классу и не создавал его
def save_messages(messages: Iterable[dict[str, Any]]) -> SaveReport:
    return Storage().save_messages(messages)


def get_messages(chat_id: int | None = None, since: Any = None,
                 until: Any = None,
                 author_id: str | int | None = None, limit: int | None = 50) -> \
list[dict[str, Any]]:
    return Storage().get_messages(chat_id, since, until, author_id, limit)


def get_messages_in_window(
    chat_ids: Sequence[int],
    start_utc: str,
    end_utc: str,
    *,
    limit_per_chat: int | None = None,
    include_reply_parents: bool = False,
) -> list[dict[str, Any]]:
    """Reads a UTC window for authorized chats from the configured DB."""
    if not chat_ids:
        return []
    return Storage().get_messages_in_window(
        chat_ids, start_utc, end_utc, limit_per_chat=limit_per_chat,
        include_reply_parents=include_reply_parents,
    )


def get_message(chat_id: int, message_id: int) -> dict[str, Any] | None:
    """Reads one message by its chat and message IDs from the configured DB."""
    return Storage().get_message(chat_id, message_id)


def list_chats() -> list[dict[str, Any]]:
    return Storage().list_chats()


def upsert_source(source: contracts.SourceRegistrationV1) -> None:
    """Stores the current Telegram source snapshot in the configured DB."""
    Storage().upsert_source(source)


def save_user_preferences(
    user_id: int, preferences: models.UserPreferences
) -> None:
    """Replaces the user's saved courses and summary type."""
    Storage().save_user_preferences(user_id, preferences)


def get_user_preferences(user_id: int) -> models.UserPreferences | None:
    """Returns the user's stored preferences, or None before the first save."""
    return Storage().get_user_preferences(user_id)



def apply_telegram_events(
    events: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Applies one Telegram delivery batch to the configured DB."""
    return Storage().apply_telegram_events(events)


def switch_receiver_stream(
    receiver_id: str, expected_stream_id: str, new_stream_id: str
) -> None:
    """Explicitly switches the configured DB to the replacement stream."""
    Storage().switch_receiver_stream(receiver_id, expected_stream_id, new_stream_id)


def save_receiver_snapshot(snapshot: Mapping[str, Any]) -> None:
    """Stores a receiver health snapshot in the configured DB."""
    Storage().save_receiver_snapshot(snapshot)


def get_sources(chat_ids: Sequence[int]) -> list[dict[str, Any]]:
    """Reads requested known Telegram sources from the configured DB."""
    return Storage().get_sources(chat_ids)


def get_source_coverage(
    chat_id: int, from_utc: str, to_utc: str
) -> dict[str, Any]:
    """Reads the coverage evidence for one chat and UTC period."""
    return Storage().get_source_coverage(chat_id, from_utc, to_utc)
