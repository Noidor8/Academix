"""Run a small matched OpenRouter benchmark through the Academix DB path."""

import argparse
from collections.abc import Sequence
import configparser
import datetime
import hashlib
import json
import os
import pathlib
import subprocess
import tempfile
import time
from typing import Any

from academix.db import models
from academix.db import storage
from academix_agent import agent


_DIRECTORY = pathlib.Path(__file__).resolve().parent
_ROOT = _DIRECTORY.parent
_DATA = _DIRECTORY / "telegram_model_cases.json"
_PROMPT = _ROOT / "src" / "academix_agent" / "system_prompt.txt"
_MAX_TOKENS = 1800
_TIMEOUT = 40
_INTERVAL = 6
_MODELS = (
    "nvidia/nemotron-3.5-super-vl:free",
    "google/gemma-4-31b-it:free",
    "z-ai/glm-5.3:free",
    "google/gemma-4-26b-a4b-it:free",
)


class BenchmarkClient(agent.OpenRouterClient):
    """Uses the production JSON mode with a smaller completion budget."""

    def generation_options(self) -> dict[str, Any]:
        return {**super().generation_options(), "max_tokens": _MAX_TOKENS}


def _context(case: dict[str, Any]) -> agent.PreparedContext:
    """Replays synthetic Telegram writes and reads the production DB window."""
    request = agent.SummaryRequest(**case["request"])
    for row in case["writes"]:
        if set(row) != set(models.FIELDS):
            raise ValueError(f"Invalid Telegram DB input in {case['id']}")
    with tempfile.TemporaryDirectory(prefix="academix-benchmark-") as work:
        db = storage.Storage(pathlib.Path(work) / "case.sqlite")
        report = db.save_messages(case["writes"])
        rows = db.get_messages_in_window(
            [int(request.chat_id)], request.period_start, request.period_end,
            include_reply_parents=True,
        )
    context = agent.prepare_context(request, agent.messages_from_rows(rows))
    if report.skipped or context is None:
        raise ValueError(f"Could not prepare benchmark case {case['id']}")
    actual = json.loads(context.user_prompt)
    for group in ("messages", "reply_parents"):
        ids = [int(message["id"]) for message in actual.get(group, [])]
        if ids != case["expected_ids"][group]:
            raise ValueError(f"Unexpected {group} in {case['id']}: {ids}")
    for message in actual["messages"]:
        if message["text"] != case["writes_by_id_text"][message["id"]]:
            raise ValueError(f"Unexpected stored text in {case['id']}")
    return context


def _key() -> str:
    settings = configparser.ConfigParser(interpolation=None)
    settings.read(_ROOT / ".local" / "agent.ini", encoding="utf-8-sig")
    key = os.environ.get("OPENROUTER_API_KEY") or settings.get(
        "openrouter", "api_key", fallback="",
    )
    if not key.strip():
        raise SystemExit("Set OPENROUTER_API_KEY or .local/agent.ini")
    return key.strip()


def _measure(
    client: BenchmarkClient, prompt: str, context: agent.PreparedContext,
) -> dict[str, Any]:
    raw = parsed = None
    started = time.monotonic()
    retry_after = None
    try:
        raw = client.complete(
            system_prompt=prompt, user_prompt=context.user_prompt,
        )
        parsed = context.parse(raw).to_dict()
        status = "ok"
    except agent.AgentError as error:
        status = error.code
        retry_after = error.retry_after
    return {
        "status": status,
        "latency_seconds": round(time.monotonic() - started, 3),
        "response_model": client.response_model,
        "retry_after_seconds": retry_after,
        "usage": client.usage,
        "raw": raw,
        "parsed": parsed,
    }


def _run(
    output: pathlib.Path,
    prepared: Sequence[tuple[str, agent.PreparedContext]],
    model_ids: Sequence[str],
) -> None:
    key = _key()
    prompt = _PROMPT.read_text(encoding="utf-8")
    example = BenchmarkClient(key, model_ids[0], timeout=_TIMEOUT)
    options = example.generation_options()
    del options["model"]
    metadata = {
        "utc_started": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "base_commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=_ROOT, text=True,
        ).strip(),
        "sha256": {
            path.relative_to(_ROOT).as_posix():
                hashlib.sha256(path.read_bytes()).hexdigest()
            for path in (_DATA, _PROMPT, pathlib.Path(__file__).resolve())
        },
        "cases": [case_id for case_id, _ in prepared],
        "models": list(model_ids),
        "timeout_seconds": _TIMEOUT,
        "minimum_start_interval_seconds": _INTERVAL,
        "generation_options": options,
    }
    next_start = time.monotonic()
    with output.open("x", encoding="utf-8") as destination:
        print(json.dumps({"metadata": metadata}), file=destination, flush=True)
        for index, (case_id, context) in enumerate(prepared):
            offset = index % len(model_ids)
            order = model_ids[offset:] + model_ids[:offset]
            for model_id in order:
                time.sleep(max(0, next_start - time.monotonic()))
                next_start = time.monotonic() + _INTERVAL
                client = BenchmarkClient(key, model_id, timeout=_TIMEOUT)
                row = {
                    "case": case_id, "model": model_id,
                    **_measure(client, prompt, context),
                }
                print(
                    json.dumps(row, ensure_ascii=False),
                    file=destination, flush=True,
                )
                print(case_id, model_id, row["status"], flush=True)
                usage = row["usage"] or {}
                cost = usage.get("cost")
                if isinstance(cost, (int, float)) and cost > 0:
                    raise SystemExit("OpenRouter reported nonzero cost")
                if (row["status"] == "configuration"
                        or (row["retry_after_seconds"] or 0) > 30):
                    raise SystemExit("Provider configuration or cooldown stop")
                next_start = max(
                    next_start,
                    time.monotonic() + (row["retry_after_seconds"] or 0),
                )


def main() -> None:
    """Validate the dataset locally or run at most sixteen inference calls."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=pathlib.Path)
    parser.add_argument("--model", action="append", choices=_MODELS)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    model_ids = tuple(args.model or _MODELS)
    if len(set(model_ids)) != len(model_ids):
        parser.error("Each free model may be selected once")
    if args.check == bool(args.output):
        parser.error("Choose --check or --output")
    cases = json.loads(_DATA.read_bytes())
    prepared = [(case["id"], _context(case)) for case in cases]
    if args.check:
        for case_id, context in prepared:
            print(case_id, len(context.user_prompt), "characters")
        return
    _run(args.output, prepared, model_ids)


if __name__ == "__main__":
    main()
