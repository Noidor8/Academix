"""Передача параметров запроса агенту суммаризации."""

import asyncio
from collections.abc import Iterator
from configparser import ConfigParser
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any

from academix.bot import validation
from academix.db import storage
from academix_agent import agent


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


async def call_agent(request: dict[str, Any]) -> dict[str, Any]:
    """Передать чат, период и пожелание; агент сам получает сообщения из БД."""
    summary = agent.SummaryRequest(
        **validation.validate_request(request),
        summary_type=request.get("summary_type", "full"),
        queue_claim=_QUEUE_CLAIM.get(),
    )
    return await asyncio.to_thread(_summarize, summary)


def _summarize(request: agent.SummaryRequest) -> dict[str, Any]:
    settings = ConfigParser(interpolation=None)
    path = Path(__file__).resolve().parents[3] / ".local/agent.ini"
    settings.read(path, encoding="utf-8-sig")
    client = agent.OpenRouterClient(
        api_key=settings.get("openrouter", "api_key", fallback="").strip(),
        model=settings.get("openrouter", "model", fallback="").strip(),
        timeout=45,
    )
    return agent.summarize_cached(request, client, storage.Storage())
