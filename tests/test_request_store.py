"""Tests persistent generation and delivery claims in the main database."""

from concurrent import futures
from contextlib import closing
import json
import sqlite3
import threading

import pytest

from academix.db import requests
from academix.db import storage


@pytest.fixture
def queue(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(requests.time, "time", lambda: clock[0])
    path = tmp_path / "academix.db"
    return storage.Storage(path).requests, path, clock


def _submit(store, request_id="first", *, user_id=7, deadline_at=200):
    return store.submit(
        request_id, user_id, 77, 12, {"selected": [-100123]},
        deadline_at=deadline_at,
    )


def _race(first, second):
    barrier = threading.Barrier(2)

    def start(operation):
        barrier.wait(timeout=5)
        return operation()

    with futures.ThreadPoolExecutor(max_workers=2) as pool:
        contenders = [pool.submit(start, op) for op in (first, second)]
        return [contender.result(timeout=10) for contender in contenders]


def test_submit_owner_and_cancel(queue):
    store, _, _ = queue
    assert _submit(store) == "accepted"
    assert _submit(store, deadline_at=300) == "duplicate"
    assert _submit(store, user_id=8) == "conflict"
    assert store.submit(
        "first", 7, 77, 12, {"selected": [-100456]}, deadline_at=200,
    ) == "conflict"
    assert _submit(store, "another") == "busy"
    assert store.get_status("first", 8) is None
    assert store.recovery_payload("first", 8) is None
    assert store.cancel(8, "first") is None
    assert store.active_status(7) == "queued"
    assert store.cancel(7)["delivery_chat_id"] == 77
    assert store.get_status("first", 7) == "cancelled"
    assert _submit(store) == "duplicate"
    assert _submit(store, "another") == "accepted"


def test_competing_claims_and_stale_worker(queue):
    store, path, clock = queue
    other = storage.Storage(path).requests
    assert _submit(store) == "accepted"
    claims = _race(
        lambda: store.claim(lease_seconds=10),
        lambda: other.claim(lease_seconds=10),
    )
    assert claims.count(None) == 1
    old = next(claim for claim in claims if claim is not None)
    assert old["claimed_at"] == 100
    assert old["lease_until"] == 110
    assert old["deadline_at"] == 200
    assert old["attempt_count"] == 1
    assert old["payload"]["selected"] == [-100123]
    assert store.cancel(7, "first") is None

    clock[0] = 110
    current = other.claim(lease_seconds=10)
    assert current["attempt_count"] == 2
    assert current["claim_token"] != old["claim_token"]
    token = old["claim_token"]
    assert not store.complete("first", token, "ready", [])
    assert not store.complete("first", token, "failed", [])
    assert not store.retry("first", token, next_attempt_at=115)
    assert not store.renew("first", token, lease_seconds=20)
    assert other.complete("first", current["claim_token"], "ready", [])
    assert store.get_status("first", 7) == "ready"


def test_cancel_races_with_claim(queue):
    store, path, _ = queue
    other = storage.Storage(path).requests
    assert _submit(store) == "accepted"
    claimed, cancelled = _race(
        lambda: store.claim(lease_seconds=10),
        lambda: other.cancel(7, "first"),
    )
    assert (claimed is None) != (cancelled is None)
    assert store.get_status("first", 7) == (
        "running" if claimed is not None else "cancelled"
    )


def test_retry_schedule_and_deadline(queue):
    store, _, clock = queue
    assert _submit(store, deadline_at=130) == "accepted"
    first = store.claim(lease_seconds=5)
    assert not store.retry("first", first["claim_token"], next_attempt_at=130)
    assert store.retry("first", first["claim_token"], next_attempt_at=115)
    clock[0] = 114
    assert store.claim(lease_seconds=10) is None
    clock[0] = 115
    claim = store.claim(lease_seconds=10)
    assert claim["attempt_count"] == 2
    assert claim["next_attempt_at"] == 115
    assert store.renew("first", claim["claim_token"], lease_seconds=60)
    clock[0] = 125
    assert store.claim(lease_seconds=10) is None
    clock[0] = 130
    assert not store.complete("first", claim["claim_token"], "ready", [])
    assert store.claim(lease_seconds=10) is None
    assert store.get_status("first", 7) == "failed"
    assert store.recovery_payload("first", 7) == {"selected": [-100123]}
    assert store.recovery_payload("first", 8) is None
    delivery = store.claim_delivery(lease_seconds=10)
    assert delivery["result"][0][2] == "timeout"
    assert _submit(store, "another") == "accepted"


@pytest.mark.parametrize("status", ["partial", "ready"])
def test_restart_resumes_delivery_without_generation(queue, status):
    store, path, clock = queue
    assert _submit(store) == "accepted"
    store = storage.Storage(path).requests
    claim = store.claim(lease_seconds=20)
    chunks = [[-100123, "Первый текст"], [-100123, "Второй текст"]]
    assert store.complete("first", claim["claim_token"], status, chunks)

    other = storage.Storage(path).requests
    deliveries = _race(
        lambda: store.claim_delivery(lease_seconds=10),
        lambda: other.claim_delivery(lease_seconds=10),
    )
    assert deliveries.count(None) == 1
    delivery = next(item for item in deliveries if item is not None)
    assert delivery["delivery_chat_id"] == 77
    assert delivery["panel_id"] == 12
    assert delivery["result"] == chunks
    token = delivery["delivery_token"]
    assert not store.finish_delivery("first", token)
    assert store.record_chunk("first", token, 0)
    assert not store.record_chunk("first", token, 0)
    assert store.finish_delivery("first", token, retry_at=110)

    store = storage.Storage(path).requests
    assert store.claim_delivery(lease_seconds=10) is None
    assert store.claim(lease_seconds=20) is None
    clock[0] = 110
    abandoned = store.claim_delivery(lease_seconds=5)
    clock[0] = 115
    resumed = store.claim_delivery(lease_seconds=5)
    assert resumed["next_chunk"] == 1
    assert resumed["status"] == status
    assert resumed["result"] == chunks
    assert not store.record_chunk("first", abandoned["delivery_token"], 1)
    token = resumed["delivery_token"]
    assert store.record_chunk("first", token, 1)
    assert store.finish_delivery("first", token)
    assert store.claim_delivery(lease_seconds=10) is None

    with closing(sqlite3.connect(path)) as conn:
        saved = conn.execute(
            """SELECT delivery_status, next_chunk, attempt_count, result
            FROM summary_requests WHERE request_id = ?""",
            ("first",),
        ).fetchone()
    assert saved[:3] == ("sent", 2, 1)
    assert json.loads(saved[3]) == chunks


def test_due_queued_request_times_out_without_claim(queue):
    store, _, clock = queue
    assert _submit(store, deadline_at=110) == "accepted"
    clock[0] = 110
    assert _submit(store, "another") == "accepted"
    assert store.get_status("first", 7) == "failed"
    claim = store.claim(lease_seconds=10)
    assert claim["request_id"] == "another"
