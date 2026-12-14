"""Inspects the local Telegram inbox and requeues isolated events on request."""

from __future__ import annotations

import argparse
import contextlib
import datetime
import json
import math
import os
import pathlib
import sqlite3

from academix.telegram import inbox as telegram_inbox
from academix.telegram import journal


def _positive_seconds(value: str) -> float:
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError(
            "threshold must be positive and finite"
        )
    return seconds


def _age(timestamp: str | None, now: datetime.datetime) -> float | None:
    if timestamp is None:
        return None
    return (now - journal.instant(timestamp)).total_seconds()


def _inspect(
    path: pathlib.Path,
    *,
    legacy: bool,
    poll_after: float,
    backlog_after: float,
    show_quarantine: bool,
) -> dict:
    now = datetime.datetime.now(datetime.timezone.utc)
    uri = path.resolve().as_uri() + "?mode=ro"
    with contextlib.closing(sqlite3.connect(uri, uri=True)) as connection:
        connection.execute("BEGIN")
        log = journal.TelegramJournal(connection)
        result = log.health(journal.text(now), legacy=legacy)
        if show_quarantine:
            result["quarantined"] = log.quarantined()
    poll_age = _age(result["last_poll_succeeded_at_utc"], now)
    oldest = _age(result["oldest_pending_received_at_utc"], now)
    failure_age = _age(result["error_since_utc"], now)
    overdue = None
    if oldest is not None:
        overdue = oldest > backlog_after
    elif result["pending_count"] == 0:
        overdue = False
    return dict(
        result,
        poll_age_seconds=poll_age,
        poll_stale=(
            None if poll_age is None else not 0 <= poll_age <= poll_after
        ),
        backlog_age_seconds=oldest,
        backlog_overdue=overdue,
        error_age_seconds=failure_age,
    )


def main() -> int:
    """Prints safe JSON health output for the selected local inbox."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inbox", type=pathlib.Path)
    parser.add_argument(
        "--mode", choices=("legacy", "v1"),
        default=os.getenv("ACADEMIX_TELEGRAM_DELIVERY_MODE", "legacy"),
    )
    parser.add_argument(
        "--poll-stale-after", type=_positive_seconds, default=90
    )
    parser.add_argument(
        "--backlog-warn-after", type=_positive_seconds, default=90
    )
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--quarantine", action="store_true")
    action.add_argument("--retry", type=int, metavar="EVENT_SEQ")
    args = parser.parse_args()
    path = args.inbox or telegram_inbox.default_path()
    if args.retry is not None and args.retry < 1:
        parser.error("--retry requires a positive event sequence")
    try:
        if args.retry is not None:
            # mode=rw refuses to create a database at an incorrect path.
            uri = path.resolve().as_uri() + "?mode=rw"
            with contextlib.closing(
                sqlite3.connect(uri, uri=True)
            ) as connection:
                log = journal.TelegramJournal(connection)
                requeued = log.retry_quarantined(args.retry)
            print(json.dumps({"event_seq": args.retry, "requeued": requeued}))
            return 0 if requeued else 1
        result = _inspect(
            path,
            legacy=args.mode == "legacy",
            poll_after=args.poll_stale_after,
            backlog_after=args.backlog_warn_after,
            show_quarantine=args.quarantine,
        )
        print(json.dumps(result, indent=2))
    except (OSError, sqlite3.Error, TypeError, ValueError):
        print(json.dumps({
            "last_error_code": "inbox_unavailable",
            "last_poll_succeeded_at_utc": None,
            "last_transfer_succeeded_at_utc": None,
            "pending_count": None,
            "quarantined_count": None,
            "oldest_pending_received_at_utc": None,
            "error_age_seconds": None,
            "poll_stale": None,
            "backlog_overdue": None,
        }))
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
