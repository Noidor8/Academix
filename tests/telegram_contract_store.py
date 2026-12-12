"""Fakes the D1 transport with durable receipts for tests."""

import json
import os
import sqlite3


def apply_telegram_events(events):
    accepted, duplicate = [], []
    with sqlite3.connect(os.environ["TEST_TELEGRAM_EVENT_DB"]) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS receipts (receiver TEXT, stream TEXT, "
            "seq INTEGER, body TEXT, PRIMARY KEY(receiver,stream,seq))"
        )
        for event in events:
            key = (event["receiver_id"], event["stream_id"], event["event_seq"])
            body = json.dumps(event, sort_keys=True)
            row = db.execute(
                "SELECT body FROM receipts WHERE receiver=? AND stream=? AND "
                "seq=?",
                key,
            ).fetchone()
            identity = dict(
                receiver_id=key[0], stream_id=key[1], event_seq=key[2]
            )
            if row:
                if row[0] != body:
                    raise ValueError("event_conflict")
                duplicate.append(identity)
            else:
                db.execute("INSERT INTO receipts VALUES(?,?,?,?)", (*key, body))
                accepted.append(identity)
    return dict(
        accepted_event_ids=accepted,
        duplicate_event_ids=duplicate,
        inserted_messages=0,
        updated_messages=0,
        stale_messages=0,
    )


def save_receiver_snapshot(snapshot):
    with sqlite3.connect(os.environ["TEST_TELEGRAM_EVENT_DB"]) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS snapshots(seq INTEGER PRIMARY KEY, "
            "body TEXT)"
        )
        db.execute(
            "INSERT INTO snapshots VALUES(?,?)",
            (snapshot["snapshot_seq"], json.dumps(snapshot)),
        )
