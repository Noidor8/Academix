"""Compares free OpenRouter models and reply context on synthetic chats."""

import argparse
import asyncio
from collections.abc import Iterator, Sequence
import configparser
import dataclasses
import datetime
import hashlib
import itertools
import json
import math
import os
import pathlib
import re
import statistics
import subprocess
import time
from typing import Any

import aiohttp

from academix_agent import agent
from academix_agent import async_generation


_ROOT = pathlib.Path(__file__).resolve().parent
_PROMPT = _ROOT.parent / "src/academix_agent/system_prompt.txt"
_MODELS = (
    "nvidia/nemotron-3.5-super-vl:free",
    "meta/muse-ember-1.1:free",
    "liquid/lfm-3-1.7b:free",
)
_REQUEST = agent.SummaryRequest(
    "-1001234567890", "2026-10-14T00:00:00Z", "2026-10-15T00:00:00Z",
)
_SECTIONS = ("homework", "deadlines", "key_points", "uncertainties")


def _messages(example: dict[str, Any]) -> list[agent.Message]:
    all_messages = {
        row["id"]: agent.Message(
            row["id"], row["timestamp"], row["author"], row["text"],
            row.get("reply_to"),
        )
        for row in example["messages"]
    }
    return [
        dataclasses.replace(
            message,
            reply_parent=all_messages.get(message.reply_to_message_id),
        )
        for message in all_messages.values()
        if _REQUEST.period_start <= message.timestamp < _REQUEST.period_end
    ]


def _context(
    example: dict[str, Any], include_replies: bool,
) -> agent.PreparedContext | None:
    return agent.prepare_context(
        _REQUEST, _messages(example), include_replies=include_replies,
    )


def grade(
    result: dict[str, Any] | None, facts: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Counts anchored fact and source matches without exact text equality."""
    scores = {
        "facts_found": 0, "facts_expected": len(facts),
        "items_predicted": 0, "deadline_right": 0, "deadline_expected": 0,
        "deadline_checked": 0, "source_items": 0, "sources_correct": 0,
        "homework_found": 0, "homework_expected": 0, "homework_predicted": 0,
    }
    scores["homework_expected"] = sum(
        item["section"] == "homework" for item in facts
    )
    scores["deadline_expected"] = sum(
        item["section"] in {"homework", "deadlines"} for item in facts
    )
    unmatched = list(facts)
    unknown_items = []
    issues = []
    if result is None:
        return {**scores, "unmatched_items": [], "missing_facts": [
            item["label"] for item in unmatched
        ], "mismatches": []}

    for section in _SECTIONS:
        for item in result[section]:
            scores["items_predicted"] += 1
            scores["source_items"] += 1
            scores["homework_predicted"] += section == "homework"
            item_text = " ".join(
                item.get(field, "")
                for field in ("title", "description", "text")
            )
            sources = set(item["source_message_ids"])
            match = next((
                fact for fact in unmatched
                if fact["section"] == section
                and re.search(fact["pattern"], item_text, re.IGNORECASE)
            ), None)
            if match is None:
                unknown_items.append({"section": section, "item": item})
                continue
            unmatched.remove(match)
            scores["facts_found"] += 1
            scores["homework_found"] += section == "homework"
            if set(match["required"]) <= sources <= set(match["sources"]):
                scores["sources_correct"] += 1
            else:
                issues.append({"fact": match["label"], "error": "sources"})
            if section in {"homework", "deadlines"}:
                scores["deadline_checked"] += 1
                expected = match["deadline"]
                actual = item.get("deadline")
                good = (
                    bool(actual and re.search(expected, actual, re.IGNORECASE))
                    if expected else actual is None
                )
                scores["deadline_right"] += good
                if not good:
                    issues.append({
                        "fact": match["label"], "error": "deadline",
                        "expected_pattern": expected, "observed": actual,
                    })

    return {
        **scores, "unmatched_items": unknown_items,
        "missing_facts": [item["label"] for item in unmatched],
        "mismatches": issues,
    }


def _api_key() -> str:
    settings = configparser.ConfigParser(interpolation=None)
    settings.read(_ROOT.parent / ".local/agent.ini", encoding="utf-8-sig")
    key = os.getenv("OPENROUTER_API_KEY") or settings.get(
        "openrouter", "api_key", fallback=""
    )
    if not key.strip():
        raise ValueError("Set OPENROUTER_API_KEY or .local/agent.ini")
    return key.strip()


def _sha(path: pathlib.Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _metadata(
    dataset: pathlib.Path, examples: list[dict[str, Any]],
    models: Sequence[str],
    client: agent.OpenRouterClient, rpm: int,
) -> dict[str, Any]:
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=_ROOT, text=True,
    ).strip()
    return {
        "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "base_commit": commit,
        "prompt_sha256": _sha(_PROMPT),
        "dataset_sha256": _sha(dataset),
        "code_sha256": {
            name: _sha(_ROOT.parent / name) for name in (
                "src/academix_agent/agent.py",
                "src/academix_agent/async_generation.py",
                "experiments/evaluate.py",
            )
        },
        "dataset": dataset.name, "case_ids": [item["id"] for item in examples],
        "models": models, "calls_per_minute": rpm,
        "timeout_seconds": client.timeout,
        "generation_options": client.generation_options(),
    }


async def _measure(
    session: aiohttp.ClientSession, key: str, model: str, mode: str,
    example: dict[str, Any], prompt: str,
) -> dict[str, Any]:
    client = agent.OpenRouterClient(key, model, timeout=30)
    context = _context(example, mode == "replies")
    result = raw = None
    status = "empty"
    retry_after = None
    started = time.monotonic()
    try:
        if context is not None:
            raw = await async_generation.complete(
                session, client, prompt, context.user_prompt,
            )
            result = context.parse(raw).to_dict()
            status = "ok"
        else:
            result = agent.empty_summary().to_dict()
    except agent.AgentError as error:
        status = error.code
        retry_after = error.retry_after
    usage = client.usage
    return {
        "case": example["id"], "model": model, "context": mode,
        "status": status,
        "provider_called": context is not None,
        "response_model": client.response_model,
        "latency_seconds": round(time.monotonic() - started, 4),
        "retry_after_seconds": retry_after, "usage": usage,
        "raw": raw, "parsed": result,
        "grade": grade(result, example["facts"]),
    }


def _latency(values: Sequence[float]) -> tuple[float | None, float | None]:
    if not values:
        return None, None
    ordered = sorted(values)
    p95_index = math.ceil(0.95 * len(ordered)) - 1
    return statistics.median(ordered), ordered[p95_index]


def summarize(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregates denominators, validity, latency and actual billed usage."""
    arms = sorted({(row["model"], row["context"]) for row in runs})
    table = []
    for model, context in arms:
        subset = [
            row for row in runs
            if (row["model"], row["context"]) == (model, context)
        ]
        calls = [row for row in subset if row["provider_called"]]
        median, p95 = _latency([row["latency_seconds"] for row in calls])
        valid_median, valid_p95 = _latency([
            row["latency_seconds"] for row in calls if row["status"] == "ok"
        ])
        costs = []
        for row in calls:
            usage = row["usage"] or {}
            cost = usage.get("cost")
            if isinstance(cost, (int, float)):
                costs.append(cost)
        totals = {
            key: sum(row["grade"][key] for row in subset)
            for key, value in subset[0]["grade"].items()
            if isinstance(value, int)
        }
        table.append({
            "model": model, "context": context, "examples": len(subset),
            "calls": len(calls),
            "valid": sum(row["status"] == "ok" for row in calls),
            "status_counts": {
                status: sum(row["status"] == status for row in subset)
                for status in sorted({row["status"] for row in subset})
            },
            "median_seconds": median, "p95_seconds": p95,
            "valid_median_seconds": valid_median,
            "valid_p95_seconds": valid_p95,
            "known_cost_usd": round(sum(costs), 8) if costs else None,
            "calls_with_reported_cost": len(costs), **totals,
            "unmatched_items": sum(
                len(row["grade"]["unmatched_items"]) for row in subset
            ),
        })
    return table


async def run(
    examples: list[dict[str, Any]], models: Sequence[str], key: str,
    rpm: int, output: pathlib.Path, metadata: dict[str, Any],
    *, replies_only: bool,
) -> None:
    """Runs trials at a fixed maximum rate and saves the raw answers."""
    prompt = _PROMPT.read_text(encoding="utf-8")
    arms = [(model, "replies") for model in models]
    if not replies_only:
        arms.append((models[0], "flat"))
    metadata["arms"] = arms
    results = []
    last_start = 0.0
    paused_until = 0.0
    lock = asyncio.Lock()
    async with aiohttp.ClientSession(trust_env=True) as session:
        with output.open("x", encoding="utf-8") as destination:
            destination.write(json.dumps({"metadata": metadata}) + "\n")

            async def worker(
                jobs: Iterator[tuple[dict[str, Any], tuple[str, str]]],
            ) -> None:
                nonlocal last_start, paused_until
                for example, (model, mode) in jobs:
                    if _messages(example):
                        async with lock:
                            delay = max(last_start + 60 / rpm, paused_until)
                            remaining = delay - time.monotonic()
                            if remaining > 90:
                                return
                            await asyncio.sleep(max(0.0, remaining))
                            last_start = time.monotonic()
                    row = await _measure(
                        session, key, model, mode, example, prompt,
                    )
                    if row["retry_after_seconds"] is not None:
                        paused_until = max(
                            paused_until,
                            time.monotonic() + row["retry_after_seconds"],
                        )
                    results.append(row)
                    encoded = json.dumps(row, ensure_ascii=False)
                    destination.write(encoded + "\n")
                    destination.flush()
                    print(
                        len(results), example["id"], model, mode, row["status"],
                        flush=True,
                    )

            async with asyncio.TaskGroup() as group:
                jobs = iter(itertools.product(examples, arms))
                for _ in range(3):
                    group.create_task(worker(jobs))

    table = summarize(results)
    output.with_suffix(".summary.json").write_text(
        json.dumps(table, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def merge_runs(paths: Sequence[pathlib.Path]) -> list[dict[str, Any]]:
    """Combines disjoint cases measured with the same prompt and parameters."""
    all_runs = []
    baseline = None
    seen = set()
    for path in paths:
        with path.open(encoding="utf-8") as file:
            metadata = json.loads(next(file))["metadata"]
            options = metadata["generation_options"].copy()
            options.pop("model")
            version = (
                metadata["dataset_sha256"], metadata["prompt_sha256"],
                metadata["timeout_seconds"], options,
            )
            if baseline is not None and version != baseline:
                raise ValueError(
                    f"Different evaluation settings in {path.name}"
                )
            baseline = version
            for line in file:
                row = json.loads(line)
                identity = (row["case"], row["model"], row["context"])
                if identity in seen:
                    raise ValueError(f"Duplicate evaluation row: {identity}")
                seen.add(identity)
                all_runs.append(row)
    return summarize(all_runs)


def main() -> None:
    """Runs the chosen preregistered dataset and model variants."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--split", choices=("development", "test"), default="test",
    )
    parser.add_argument("--limit", type=int)
    parser.add_argument("--skip", type=int, default=0)
    parser.add_argument("--replies-only", action="store_true")
    parser.add_argument("--case-id", action="append", default=[])
    parser.add_argument("--model", action="append", default=None)
    parser.add_argument("--rpm", type=int, default=12)
    parser.add_argument("--combine", type=pathlib.Path, nargs="+")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args()
    if args.combine:
        table = merge_runs(args.combine)
        with args.output.open("x", encoding="utf-8") as file:
            json.dump(table, file, ensure_ascii=False, indent=2)
            file.write("\n")
        return
    models = tuple(args.model or _MODELS)
    if not all(model.endswith(":free") for model in models):
        parser.error("Use explicitly free :free model IDs")
    if not 1 <= args.rpm <= 20 or (args.limit is not None and args.limit < 1):
        parser.error("Use 1–20 RPM and a positive case limit")
    dataset = _ROOT / f"{args.split}.json"
    examples = json.loads(dataset.read_bytes())
    if args.case_id:
        examples = [row for row in examples if row["id"] in args.case_id]
    if args.skip < 0:
        parser.error("--skip must be non-negative")
    examples = examples[args.skip:][:args.limit]
    if not examples:
        parser.error("No cases selected")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    key = _api_key()
    client = agent.OpenRouterClient(key, models[0], timeout=30)
    metadata = _metadata(dataset, examples, models, client, args.rpm)
    asyncio.run(run(
        examples, models, key, args.rpm, args.output, metadata,
        replies_only=args.replies_only,
    ))


if __name__ == "__main__":
    main()
