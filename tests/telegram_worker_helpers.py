"""Importable spawn targets for exercising collector process failures."""
import os
import sqlite3
import time
from pathlib import Path


def faulting_collector(path, stop):
    from academix.telegram import receiver
    from academix.telegram.worker import _collector_entry

    marker = os.getenv("TEST_COLLECTOR_WAIT_FOR_POLL")
    if marker:
        deadline = time.monotonic() + 5
        while not Path(marker).exists():
            if time.monotonic() > deadline:
                raise SystemExit(2)
            time.sleep(0.01)

    if os.environ["TEST_COLLECTOR_RETURNS"] == "1":
        receiver._collect = lambda path, stop: None
    else:
        def fail_open(path):
            raise sqlite3.OperationalError("private payload and secret token")
        receiver._inbox = fail_open
    _collector_entry(path, stop)
