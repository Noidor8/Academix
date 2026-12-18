"""Передача параметров запроса агенту суммаризации."""

import asyncio
import dataclasses
import os
import time
from collections.abc import Iterator
from configparser import ConfigParser
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any

from academix.bot import validation
from academix.db import storage
from academix_agent import agent
from academix_agent import async_generation


_QUEUE_CLAIM: ContextVar[tuple[str, str] | None] = ContextVar(
    "summary_queue_claim", default=None,
)


@contextmanager
def use_queue_claim(request_id: str, token: str) -> Iterator[None]:
    """Provides the worker's trusted D2 claim to this generation task."""
    previous = _QUEUE_CLAIM.set((request_id, token))
    try:
        yield
    finally:
        _QUEUE_CLAIM.reset(previous)


@dataclasses.dataclass
class Attempt:
    """Tracks retry hints from the courses in one D2 attempt."""

    generation: async_generation.Generation
    deadline: float
    course_seconds: float = 60
    retry_at: float | None = None
    shared_pending: bool = False

    def request_retry(self, retry_after: float | None = None) -> None:
        """Records the latest provider deadline before rescheduling."""
        self.retry_at = max(
            self.retry_at or 0, time.time() + (retry_after or 0)
        )


_ATTEMPT: ContextVar[Attempt | None] = ContextVar(
    "summary_attempt", default=None,
)


@contextmanager
def use_attempt(attempt: Attempt | None) -> Iterator[None]:
    """Makes the shared async runtime available to the course service."""
    previous = _ATTEMPT.set(attempt)
    try:
        yield
    finally:
        _ATTEMPT.reset(previous)


def remaining_time() -> float | None:
    """Returns the shared attempt budget, reserving time to save its outcome."""
    attempt = _ATTEMPT.get()
    if attempt is None:
        return None
    return max(0.0, min(attempt.course_seconds, attempt.deadline - time.time() - 0.5))


def wait_for_shared_work() -> None:
    """Marks a D4 subscriber for rescheduling without occupying a worker."""
    attempt = _ATTEMPT.get()
    if attempt is not None:
        attempt.shared_pending = True


def request_retry(retry_after: float | None = None) -> None:
    """Sends a temporary failure hint to the active queue handler."""
    attempt = _ATTEMPT.get()
    if attempt is not None:
        attempt.request_retry(retry_after)


async def call_agent(request: dict[str, Any]) -> dict[str, Any]:
    """Passes an authorized course and period to the active agent runtime."""
    summary = agent.SummaryRequest(
        **validation.validate_request(request),
        summary_type=request.get("summary_type", "full"),
        queue_claim=_QUEUE_CLAIM.get(),
    )
    attempt = _ATTEMPT.get()
    if attempt is not None:
        clients = await asyncio.to_thread(_configured_clients)
        return await attempt.generation.summarize(summary, clients)

    # Keep the synchronous adapter available to callers outside the runtime.
    work = asyncio.create_task(asyncio.to_thread(_summarize, summary))
    try:
        return await asyncio.shield(work)
    except asyncio.CancelledError:
        # A cancelled waiter must not leave a provider thread running behind it.
        await asyncio.gather(work, return_exceptions=True)
        raise


def _configured_clients() -> tuple[agent.OpenRouterClient, ...]:
    settings = ConfigParser(interpolation=None)
    path = Path(__file__).resolve().parents[3] / ".local/agent.ini"
    settings.read(path, encoding="utf-8-sig")
    api_key = os.getenv("OPENROUTER_API_KEY") or settings.get(
        "openrouter", "api_key", fallback=""
    )
    model = os.getenv("OPENROUTER_MODEL") or settings.get(
        "openrouter", "model", fallback=""
    )
    fallback = os.getenv("OPENROUTER_FALLBACK_MODEL") or settings.get(
        "openrouter", "fallback_model", fallback=""
    )
    fallback = fallback.strip()
    fallback_effort = os.getenv(
        "OPENROUTER_FALLBACK_REASONING_EFFORT", settings.get(
            "openrouter", "fallback_reasoning_effort", fallback="",
        ),
    ).strip()
    model = model.strip()
    if fallback and not fallback.endswith(":free"):
        raise agent.AgentError(
            "Fallback must be an explicitly configured free model",
            code="configuration",
        )
    primary = agent.OpenRouterClient(
        api_key=api_key.strip(), model=model.strip(), timeout=75,
    )
    additional = os.getenv("OPENROUTER_ADDITIONAL_API_KEYS", "").strip()
    if additional:
        extra_keys = [key.strip() for key in additional.split(",")]
        keys = [primary.api_key, *extra_keys]
        if len(keys) != 4 or len(set(keys)) != 4 or not all(keys):
            raise agent.AgentError(
                "Parallel generation requires four distinct keys",
                code="configuration",
            )
        models = (model, model, fallback or model, fallback or model)
        return tuple(
            agent.OpenRouterClient(
                api_key=key, model=name, timeout=75,
                reasoning_effort=(
                    fallback_effort if index >= 2 and fallback else ""
                ),
            )
            for index, (key, name) in enumerate(zip(keys, models))
        )
    if not fallback or fallback == model:
        return (primary,)
    return (
        primary,
        agent.OpenRouterClient(
            api_key=api_key.strip(), model=fallback.strip(), timeout=75,
            reasoning_effort=fallback_effort,
        ),
    )


def _summarize(request: agent.SummaryRequest) -> dict[str, Any]:
    client = _configured_clients()[0]
    return agent.summarize_cached(request, client, storage.Storage())
