"""Presentation of the selected course's history and receiver health."""

from datetime import datetime, time, timedelta, timezone

from academix import db


# The receiver normally publishes its health snapshot every five seconds.
SNAPSHOT_MAX_AGE = timedelta(minutes=1)
GAP_REASONS = {
    "bot_absent": "бот отсутствовал в группе",
    "receiver_outage": "сборщик сообщений был недоступен",
    "migration_unknown": "часть переписки могла не сохраниться при переносе данных",
}


def _local_time(value, zone, *, seconds=False):
    pattern = "%d.%m.%Y %H:%M:%S" if seconds else "%d.%m.%Y %H:%M"
    return value.astimezone(zone).strftime(pattern)


def _timestamp(value):
    try:
        timestamp = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return timestamp if timestamp.tzinfo is not None else None


def format_period(start, end, zone):
    local_start, local_end = start.astimezone(zone), end.astimezone(zone)
    if local_start.time() == local_end.time() == time.min:
        first = local_start.date()
        last = local_end.date() - timedelta(days=1)
        if first == last:
            return f"{first:%d.%m.%Y}"
        return f"{first:%d.%m.%Y} – {last:%d.%m.%Y} включительно"
    return f"{_local_time(start, zone)} – {_local_time(end, zone)} (конец не включён)"


def history_notes(chat_id, start, end, zone, *, now=None):
    """Read the same UTC half-open interval as the agent and render course-only notes."""
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    evidence = db.get_source_coverage(chat_id, start.isoformat(), end.isoformat())
    now = datetime.now(timezone.utc) if now is None else now
    notes = []
    source = evidence.get("source") or {}
    available = _timestamp(source.get("available_from_utc"))
    if available is None:
        notes.append("Неизвестно, с какого времени доступна история.")
    elif start < available:
        notes.append(f"Бот собирает сообщения с {_local_time(available, zone)}. Более ранняя переписка недоступна.")

    for gap in sorted(evidence.get("gaps", []), key=lambda item: item["from_utc"]):
        gap_start = max(start, datetime.fromisoformat(gap["from_utc"]))
        gap_end = _timestamp(gap["to_utc"])
        interval = f"С {_local_time(gap_start, zone, seconds=True)}"
        if gap_end is not None:
            interval += f" до {_local_time(min(end, gap_end), zone, seconds=True)}"
        else:
            interval += " (конец пропуска неизвестен)"
        reason = GAP_REASONS[gap["reason"]]
        effect = (
            "история может быть неполной" if gap["certainty"] == "possible"
            else "в этот промежуток история собиралась не полностью"
        )
        notes.append(f"{interval} {reason}, поэтому {effect}.")

    snapshot = evidence.get("receiver_snapshot") or {}
    measured = _timestamp(snapshot.get("measured_at_utc"))
    if measured is None:
        notes.append("Свежесть истории неизвестна.")
    elif not timedelta() <= now - measured <= SNAPSHOT_MAX_AGE:
        notes.append(f"Свежесть истории неизвестна. Последняя проверка · {_local_time(measured, zone)}.")
    else:
        notes.append(f"Состояние сбора проверено · {_local_time(measured, zone)}.")
        queue = next(
            (entry for entry in snapshot.get("sources", []) if entry["chat_id"] == chat_id),
            {},
        )
        pending = queue.get("pending_count")
        if pending is None:
            notes.append("Неизвестно, задерживаются ли сообщения этого курса.")
        elif pending:
            oldest = _timestamp(queue.get("oldest_pending_received_at_utc"))
            suffix = f" с {_local_time(oldest, zone)}" if oldest else ""
            notes.append(f"Часть данных ещё в очереди переноса{suffix}.")
        if queue.get("quarantined_count"):
            notes.append("Некоторые данные курса не перенесены в историю из-за сбоя.")
    return "\n".join(f"• {note}" for note in notes)


def cache_note(cached_at_utc, zone):
    timestamp = _timestamp(cached_at_utc)
    if timestamp is not None:
        return f"🗃 Сохранённая сводка от {_local_time(timestamp, zone)}."
    return ""
