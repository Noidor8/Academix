"""Executes a claimed course summary through cancellable OpenRouter HTTP."""

import asyncio
from collections.abc import Sequence
import datetime
import json
import logging
import sqlite3
import time
from typing import Any

import aiohttp

from academix.db import generation_limits
from academix.db import storage
from academix.db import summary_work
from academix_agent import agent


logger = logging.getLogger(__name__)
_MAX_RESPONSE_BYTES = 2_000_000
_FALLBACK_ERRORS = frozenset({
    "invalid_response", "invalid_sources", "unavailable", "timeout",
})


async def complete(
    session: aiohttp.ClientSession, client: agent.OpenRouterClient,
    system_prompt: str, user_prompt: str,
) -> str:
    """Consumes a bounded HTTP response and cancels I/O with its caller."""
    client.response_model = None
    client.usage = None
    try:
        async with session.post(
            f"{client.base_url}/chat/completions",
            json=client.request_payload(system_prompt, user_prompt),
            headers={"Authorization": f"Bearer {client.api_key}"},
            timeout=aiohttp.ClientTimeout(total=client.timeout),
            allow_redirects=False,
        ) as response:
            data = bytearray()
            async for chunk in response.content.iter_chunked(16_384):
                data.extend(chunk)
                if len(data) > _MAX_RESPONSE_BYTES:
                    break
            retry_after = response.headers.get("Retry-After")
            try:
                body = json.loads(data)
            except (ValueError, UnicodeError):
                body = None
            if response.status != 200:
                raise agent.provider_error(response.status, body, retry_after)
            if len(data) > _MAX_RESPONSE_BYTES:
                raise agent.AgentError(
                    "Provider response exceeds the size limit",
                    code="invalid_response",
                )
    except TimeoutError:
        raise agent.AgentError("Provider timed out", code="timeout") from None
    except aiohttp.ClientError:
        raise agent.AgentError(
            "Provider connection failed", code="unavailable"
        ) from None
    return client.decode_response(body)


class Generation:
    """Runs D4 work using the shared provider limit owned by the database."""

    def __init__(
        self, session: aiohttp.ClientSession, store: storage.Storage,
        *, calls_per_minute: int, failure_threshold: int, cooldown: float,
        attempt_seconds: float, backup_delay: float = 12,
    ) -> None:
        self._session = session
        self._store = store
        self._interval = 60.0 / calls_per_minute
        self._failure_threshold = failure_threshold
        self._cooldown = cooldown
        self._attempt_seconds = attempt_seconds
        self._backup_delay = backup_delay

    async def summarize(
        self, request: agent.SummaryRequest,
        clients: Sequence[agent.OpenRouterClient],
    ) -> dict[str, Any]:
        """Returns a current cache hit or runs work for a live D2 claim."""
        if not clients:
            raise agent.AgentError(
                "No model has been configured", code="configuration",
            )
        if request.queue_claim is None:
            raise ValueError("A live queue claim is required")
        request_id, claim_token = request.queue_claim
        request = agent.normalize_period(request)
        chat_id = int(request.chat_id)
        start = datetime.datetime.fromisoformat(request.period_start)
        end = datetime.datetime.fromisoformat(request.period_end)
        prompt = agent.Summarizer(clients[0]).system_prompt
        key = agent.summary_cache_key(request, prompt, clients)
        while True:
            revision, rows, cached = await asyncio.to_thread(
                self._store.read_summary_input, chat_id, start, end, key,
                limit=agent.MAX_CONTEXT_MESSAGES + 1,
            )
            if cached is not None:
                return cached
            decision = await asyncio.to_thread(
                self._store.summary_work.join,
                request_id, claim_token, chat_id, key, revision,
                lease_seconds=self._attempt_seconds + 5,
            )
            if decision.state == "wait":
                raise agent.AgentError(
                    "Another worker is generating this course",
                    code="shared_pending",
                )
            if decision.state == "refresh":
                continue
            if decision.state == "owner":
                return await self._run(
                    decision, request, clients, prompt, rows,
                )
            if decision.state == "ready" and decision.result is not None:
                return decision.result
            delay = None
            if decision.retry_at is not None:
                delay = max(0.0, decision.retry_at - time.time())
            raise agent.AgentError(
                "Shared generation did not complete",
                code=decision.error_code or "interrupted", retry_after=delay,
            )

    async def _run(
        self, decision: summary_work.Decision, request: agent.SummaryRequest,
        clients: Sequence[agent.OpenRouterClient], prompt: str,
        rows: list[dict[str, Any]],
    ) -> dict[str, Any]:
        assert decision.work_id is not None and decision.token is not None
        work_id, token = decision.work_id, decision.token
        assert request.queue_claim is not None
        try:
            context = agent.prepare_context(
                request, agent.messages_from_rows(rows)
            )
            if context is None:
                result, cacheable = agent.empty_summary(), False
            else:
                result, cacheable = await self._generate(
                    request.queue_claim[0], clients, prompt, context,
                )
        except agent.AgentError as error:
            retry_at = None
            if error.retry_after is not None:
                retry_at = time.time() + error.retry_after
            await asyncio.to_thread(
                self._store.summary_work.finish, work_id, token,
                error_code=error.code, retry_at=retry_at,
            )
            raise
        except sqlite3.Error:
            raise
        except Exception:
            # Release other subscribers at the worker isolation boundary.
            await asyncio.to_thread(
                self._store.summary_work.finish, work_id, token,
                error_code="unknown",
            )
            raise

        payload = agent.summary_payload(result)
        saved = await asyncio.to_thread(
            self._store.summary_work.finish, work_id, token,
            result=payload, cacheable=cacheable,
        )
        if not saved:
            raise agent.AgentError(
                "Generation lease expired", code="interrupted",
            )
        return payload

    async def _generate(
        self, request_id: str, clients: Sequence[agent.OpenRouterClient],
        prompt: str, context: agent.PreparedContext,
    ) -> tuple[agent.SummaryResult, bool]:
        if len(clients) == 4:
            return await self._race_pairs(request_id, clients, prompt, context)
        for index, client in enumerate(clients):
            try:
                result = await self._call(request_id, client, prompt, context)
                return result, client.response_model == client.model
            except agent.AgentError as error:
                if (
                    index == len(clients) - 1
                    or error.code not in _FALLBACK_ERRORS
                    or error.retry_after is not None
                ):
                    raise
        raise AssertionError("Expected at least one configured model")

    async def _race_pairs(
        self, request_id: str, clients: Sequence[agent.OpenRouterClient],
        prompt: str, context: agent.PreparedContext,
    ) -> tuple[agent.SummaryResult, bool]:
        permit = await self._acquire(clients[0], calls=2)
        first = asyncio.create_task(
            self._race_pair(
                request_id, clients[:2], prompt, context, permit=permit,
            )
        )
        tasks = [first]
        try:
            done, _ = await asyncio.wait((first,), timeout=self._backup_delay)
            if done and first.exception() is None:
                return first.result()
            tasks.append(asyncio.create_task(
                self._race_pair(request_id, clients[2:], prompt, context)
            ))
            return await _first_valid(tasks)
        finally:
            await _cancel_calls(tasks)

    async def _race_pair(
        self, request_id: str, clients: Sequence[agent.OpenRouterClient],
        prompt: str, context: agent.PreparedContext,
        *, permit: generation_limits.Permit | None = None,
    ) -> tuple[agent.SummaryResult, bool]:
        if permit is None:
            permit = await self._acquire(clients[0], calls=len(clients))
        # The existing breaker permits only one call during recovery.
        active = clients[:1] if permit.probe_token else clients

        async def validate(
            client: agent.OpenRouterClient,
        ) -> tuple[agent.SummaryResult, bool]:
            result = await self._call(
                request_id, client, prompt, context, permit=permit,
            )
            return result, client.response_model == client.model

        tasks = [asyncio.create_task(validate(client)) for client in active]
        try:
            return await _first_valid(tasks)
        finally:
            await _cancel_calls(tasks)

    async def _acquire(
        self, client: agent.OpenRouterClient, *, calls: int = 1,
    ) -> generation_limits.Permit:
        while True:
            permit = await asyncio.to_thread(
                self._store.generation_limits.acquire,
                interval=self._interval, probe_lease=client.timeout + 5,
                calls=calls,
            )
            if permit.pause_code:
                raise agent.AgentError(
                    "Provider is temporarily paused", code=permit.pause_code,
                    retry_after=permit.delay,
                )
            if not permit.delay:
                return permit
            await asyncio.sleep(permit.delay)

    async def _call(
        self, request_id: str, client: agent.OpenRouterClient,
        prompt: str, context: agent.PreparedContext,
        *, permit: generation_limits.Permit | None = None,
    ) -> agent.SummaryResult:
        if permit is None:
            permit = await self._acquire(client)
        started = time.monotonic()
        provider_code = None
        retry_after = None
        code = "cancelled"
        try:
            raw = await complete(
                self._session, client, prompt, context.user_prompt
            )
            result = context.parse(raw)
            code = "ok"
            return result
        except agent.AgentError as error:
            code = error.code
            if code in agent.TEMPORARY_ERRORS:
                provider_code, retry_after = code, error.retry_after
            raise
        finally:
            logger.info(
                "summary request_id=%s model=%s latency_ms=%.0f code=%s",
                request_id, client.model, (time.monotonic() - started) * 1000,
                code,
            )
            if code != "cancelled":
                await asyncio.to_thread(
                    self._store.generation_limits.record, permit,
                    error_code=provider_code, retry_after=retry_after,
                    failure_threshold=self._failure_threshold,
                    cooldown=self._cooldown,
                )


_Result = tuple[agent.SummaryResult, bool]


async def _first_valid(tasks: Sequence[asyncio.Task[_Result]]) -> _Result:
    errors: list[agent.AgentError] = []
    for completion in asyncio.as_completed(tasks):
        try:
            return await completion
        except agent.AgentError as error:
            errors.append(error)
    raise max(errors, key=_error_priority)


def _error_priority(error: agent.AgentError) -> tuple[bool, float, bool]:
    return (
        error.retry_after is not None, error.retry_after or 0,
        error.code in agent.TEMPORARY_ERRORS,
    )


async def _cancel_calls(tasks: Sequence[asyncio.Task[_Result]]) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
