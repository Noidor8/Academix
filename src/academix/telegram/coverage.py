"""Pure assessment of D1 evidence; no message queries, DB calls or UI text."""

from collections.abc import Mapping
import dataclasses
import math
from typing import Any

from academix.telegram import journal


@dataclasses.dataclass(frozen=True)
class CoveragePolicy:
    """Configures freshness thresholds in seconds."""

    snapshot_stale_after: float = 90
    poll_stale_after: float = 90
    backlog_warn_after: float = 90

    def __post_init__(self) -> None:
        for value in (
            self.snapshot_stale_after,
            self.poll_stale_after,
            self.backlog_warn_after,
        ):
            if not math.isfinite(value) or value <= 0:
                raise ValueError(
                    "Coverage thresholds must be positive and finite"
                )


def assess_coverage(
    evidence: Mapping[str, Any],
    as_of_utc: str,
    policy: CoveragePolicy | None = None,
) -> dict[str, Any]:
    """Assesses history coverage for the requested interval.

    Args:
        evidence: Source, gaps, and receiver snapshot from the store.
        as_of_utc: A timezone-aware timestamp for assessing freshness.
        policy: Optional freshness thresholds, in seconds.

    Returns:
        The coverage status, reason flags, and observed data boundaries.

    Raises:
        ValueError: The interval is empty or the evidence is inconsistent.
    """
    policy = policy or CoveragePolicy()
    now = journal.instant(as_of_utc)
    start, end = journal.instant(
        evidence["requested_from_utc"]
    ), journal.instant(evidence["requested_to_utc"])
    if start >= end:
        raise ValueError("Coverage interval must be nonempty")
    effective = min(end, now)
    flags = []
    incomplete = False
    unknown = False

    def flag(value, *, uncertain=True):
        nonlocal unknown
        if value not in flags:
            flags.append(value)
        unknown = unknown or uncertain

    if end > now:
        flag("interval_not_yet_elapsed")
    source = evidence.get("source")
    if source is None:
        flag("source_unknown")
    else:
        if source.get("chat_id") != evidence["chat_id"]:
            raise ValueError("Coverage source mismatch")
        available = source.get("available_from_utc")
        if available is None:
            flag("history_start_unknown")
        elif start < journal.instant(available):
            flag("before_available_from", uncertain=False)
            incomplete = True
        if source.get("active") is False:
            flag("source_inactive", uncertain=False)
        elif source.get("active") is not True:
            flag("activity_unknown")
    for gap in evidence["gaps"]:
        if gap["chat_id"] not in (None, evidence["chat_id"]):
            raise ValueError("Coverage gap mismatch")
        if journal.instant(gap["from_utc"]) < effective and (
            gap["to_utc"] is None or journal.instant(gap["to_utc"]) > start
        ):
            flag(
                (
                    "known_gap"
                    if gap["certainty"] == "confirmed"
                    else "possible_gap"
                ),
                uncertain=False,
            )
            incomplete = True
    snapshot = evidence.get("receiver_snapshot")
    observed = None
    backlog_age = None
    if snapshot is None:
        flag("receiver_snapshot_missing")
    else:
        if source and any(
            snapshot.get(k) != source.get(k)
            for k in ("receiver_id", "stream_id")
        ):
            raise ValueError("Coverage receiver mismatch")
        age = (
            now - journal.instant(snapshot["measured_at_utc"])
        ).total_seconds()
        if age < 0 or age > policy.snapshot_stale_after:
            flag("receiver_snapshot_stale")
        poll = snapshot.get("last_poll_succeeded_at_utc")
        if (
            poll is None
            or not 0
            <= (now - journal.instant(poll)).total_seconds()
            <= policy.poll_stale_after
        ):
            flag("polling_stale")
        queues = snapshot.get("sources", [])
        selected = next(
            (q for q in queues if q["chat_id"] == evidence["chat_id"]), None
        )
        counts = [q.get("pending_count") for q in queues]
        # Unassigned synthetic events may affect any group of this receiver.
        global_count = snapshot.get("pending_count")
        unassigned = (
            type(global_count) is not int
            or global_count < 0
            or any(type(c) is not int or c < 0 for c in counts)
            or global_count != sum(c for c in counts if type(c) is int)
        )
        if (
            selected is None
            or type(selected.get("pending_count")) is not int
            or unassigned
        ):
            flag("queue_unknown")
        if selected:
            count = selected.get("pending_count")
            if type(count) is int and count > 0:
                flag("pending_events")
                oldest = selected.get("oldest_pending_received_at_utc")
                if oldest is not None:
                    backlog_age = max(
                        0, (now - journal.instant(oldest)).total_seconds()
                    )
            quarantined = selected.get("quarantined_count")
            total_quarantined = snapshot.get("quarantined_count")
            if quarantined is None or total_quarantined is None:
                flag("queue_unknown")
            elif quarantined > 0 or total_quarantined > sum(
                q.get("quarantined_count") or 0 for q in queues
            ):
                flag("quarantined_events")
            if count == 0 and quarantined == 0 and not unassigned:
                observed = poll
        if snapshot.get("last_error_code"):
            flag("receiver_error")
    return dict(
        status=(
            "incomplete"
            if incomplete
            else "unknown" if unknown else "no_known_gaps"
        ),
        flags=flags,
        effective_to_utc=journal.text(effective),
        data_observed_at_utc=observed,
        backlog_age_seconds=backlog_age,
        backlog_overdue=backlog_age is not None
        and backlog_age > policy.backlog_warn_after,
    )
