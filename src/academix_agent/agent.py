"""Builds course summaries from SQLite messages or explicit fixtures."""

from __future__ import annotations

import hashlib
import json
import math
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from email import utils as email_utils
from importlib.resources import files
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from academix import db
from academix.db import normalize
from academix.db import storage


# Bump when the generated context or stored result format changes.
_SUMMARY_CACHE_VERSION = 2
_MAX_CONTEXT_CHARS = 100_000
MAX_CONTEXT_MESSAGES = 1_000
_SUMMARY_TYPES = frozenset({
    "full", "assignments", "deadlines", "announcements",
})
TEMPORARY_ERRORS = frozenset({"timeout", "unavailable", "rate_limit"})


class AgentError(RuntimeError):
    """A configuration, input, transport, or model response error."""

    def __init__(
        self, message: str, *, code: str = "unknown",
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retry_after = retry_after


class LLMClient(Protocol):
    def complete(self, *, system_prompt: str, user_prompt: str) -> str:
        """Return the assistant message content."""


@dataclass(frozen=True)
class Message:
    id: str
    timestamp: str
    author: str
    text: str
    reply_to_message_id: str | None = None
    reply_parent: Message | None = field(default=None, repr=False)


@dataclass(frozen=True)
class SummaryRequest:
    chat_id: str
    period_start: str
    period_end: str
    user_request: str = ""
    summary_type: str = "full"
    queue_claim: tuple[str, str] | None = field(
        default=None, repr=False, compare=False,
    )


@dataclass(frozen=True)
class Homework:
    title: str
    description: str
    deadline: str | None
    source_message_ids: list[str]


@dataclass(frozen=True)
class Deadline:
    title: str
    deadline: str
    source_message_ids: list[str]


@dataclass(frozen=True)
class KeyPoint:
    text: str
    source_message_ids: list[str]


@dataclass(frozen=True)
class Uncertainty:
    text: str
    source_message_ids: list[str]


@dataclass(frozen=True)
class SummaryResult:
    overview: str
    homework: list[Homework]
    deadlines: list[Deadline]
    key_points: list[KeyPoint]
    uncertainties: list[Uncertainty]

    author_names: dict[str, str] = field(default_factory=dict, repr=False, compare=False)

    has_messages: bool = field(default=True, repr=False, compare=False)

    def to_dict(self, *, include_authors: bool = False) -> dict[str, Any]:
        result = asdict(self)
        result.pop("author_names")
        result.pop("has_messages")
        if include_authors:
            for section in ("homework", "deadlines", "key_points", "uncertainties"):
                for item in result[section]:
                    item["authors"] = list(dict.fromkeys(
                        self.author_names.get(source, "неизвестен")
                        for source in item["source_message_ids"]
                    ))
        return result

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)


class OpenRouterClient:
    def __init__(
        self,
        api_key: str,
        model: str,
        base_url: str = "https://openrouter.ai/api/v1",
        timeout: float = 60,
        reasoning_effort: str = "",
    ) -> None:
        if not api_key.strip():
            raise AgentError("OPENROUTER_API_KEY is not configured", code="configuration")
        if not model.strip():
            raise AgentError("OPENROUTER_MODEL is not configured", code="configuration")
        if timeout <= 0:
            raise AgentError("Timeout must be positive")
        self.api_key = api_key
        self.model = model
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.reasoning_effort = reasoning_effort
        self.response_model: str | None = None
        self.finish_reason: str | None = None
        self.usage: dict[str, Any] | None = None

    @classmethod
    def from_env(cls) -> "OpenRouterClient":
        return cls(
            api_key=os.environ.get("OPENROUTER_API_KEY", ""),
            model=os.environ.get("OPENROUTER_MODEL", ""),
            base_url=os.environ.get(
                "OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1"
            ),
        )

    def generation_options(self) -> dict[str, Any]:
        """Returns the options that affect the generated summary."""
        options = {
            "model": self.model,
            "temperature": 0.2,
            "max_tokens": 4096,
            "provider": {"require_parameters": True},
            "response_format": {"type": "json_object"},
        }
        if self.reasoning_effort:
            options["reasoning"] = {"effort": self.reasoning_effort}
        return options

    def complete(self, *, system_prompt: str, user_prompt: str) -> str:
        self.response_model = None
        self.finish_reason = None
        self.usage = None
        payload = self.request_payload(system_prompt, user_prompt)
        request = Request(
            f"{self.base_url}/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                body = json.load(response)
        except HTTPError as error:
            with error:
                try:
                    body = json.loads(error.read(32_768))
                except (ValueError, OSError):
                    body = None
                headers = error.headers or {}
                retry_after = headers.get("Retry-After")
            raise provider_error(error.code, body, retry_after) from None
        except URLError as error:
            code = "timeout" if isinstance(error.reason, TimeoutError) else "unavailable"
            raise AgentError("OpenRouter connection failed or timed out", code=code) from error
        except TimeoutError as error:
            raise AgentError("OpenRouter request timed out", code="timeout") from error
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise AgentError("OpenRouter returned invalid JSON", code="invalid_response") from error
        except OSError as error:
            raise AgentError("OpenRouter connection failed", code="unavailable") from error

        return self.decode_response(body)

    def request_payload(
        self, system_prompt: str, user_prompt: str,
    ) -> dict[str, Any]:
        """Builds the same completion payload for each HTTP transport."""
        return {
            **self.generation_options(),
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

    def decode_response(self, body: Any) -> str:
        """Validates the provider envelope and records usage for measurement."""
        if isinstance(body, dict):
            self.usage = body.get("usage")
            model = body.get("model")
            self.response_model = model if isinstance(model, str) else None
            if isinstance(body.get("error"), dict):
                status = body["error"].get("code", 0)
                status = status if isinstance(status, int) else 0
                raise provider_error(status, body, None)
        try:
            choice = body["choices"][0]
            content = choice["message"]["content"]
            finish_reason = choice["finish_reason"]
        except (KeyError, IndexError, TypeError) as error:
            raise AgentError("OpenRouter response has an unexpected shape", code="invalid_response") from error
        if isinstance(finish_reason, str):
            self.finish_reason = finish_reason
        if finish_reason != "stop":
            raise AgentError("OpenRouter did not return a complete answer", code="invalid_response")
        if not isinstance(content, str) or not content.strip():
            raise AgentError("OpenRouter returned an empty or non-text response", code="invalid_response")
        return content


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            deadline = email_utils.parsedate_to_datetime(value)
            if deadline.tzinfo is None:
                deadline = deadline.replace(tzinfo=timezone.utc)
            seconds = (deadline - datetime.now(timezone.utc)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            return None
    return max(0.0, seconds) if math.isfinite(seconds) else None


def provider_error(
    status: int, body: Any, retry_after: str | None,
) -> AgentError:
    """Maps structured provider errors to stable codes without private text."""
    detail = body.get("error") if isinstance(body, dict) else None
    provider_code = detail.get("code") if isinstance(detail, dict) else None
    if status == 429:
        code = "rate_limit"
    elif status in {408, 504}:
        code = "timeout"
    elif status == 413 or provider_code in (
        "context_length_exceeded", "context_window_exceeded",
    ):
        code = "context_too_large"
    elif status in {401, 402, 403, 404}:
        code = "configuration"
    elif status >= 500:
        code = "unavailable"
    elif 400 <= status < 500:
        code = "provider_rejected"
    else:
        code = "invalid_response"
    return AgentError(
        f"OpenRouter HTTP {status}" if status else "OpenRouter response error",
        code=code, retry_after=_retry_after_seconds(retry_after),
    )


@dataclass(frozen=True)
class PreparedContext:
    """Prompt inputs and IDs allowed as evidence for one course."""

    user_prompt: str
    authors: dict[str, str]
    period_ids: set[str]

    def parse(self, raw_result: str) -> SummaryResult:
        """Validates citations and the required in-period anchor."""
        result = _parse_result(raw_result, set(self.authors))
        for section in (
            result.homework, result.deadlines, result.key_points,
            result.uncertainties,
        ):
            for item in section:
                if self.period_ids.isdisjoint(item.source_message_ids):
                    raise AgentError(
                        "Expected an in-period source", code="invalid_sources"
                    )
        return replace(result, author_names=self.authors)


def _prompt_message(
    message: Message, *, include_replies: bool,
) -> dict[str, str]:
    entry = {
        "id": message.id, "timestamp": message.timestamp,
        "author": message.author, "text": message.text,
    }
    if include_replies and message.reply_to_message_id is not None:
        entry["reply_to_message_id"] = message.reply_to_message_id
    return entry


def prepare_context(
    request: SummaryRequest, messages: Sequence[Message],
    *, include_replies: bool = True,
) -> PreparedContext | None:
    """Builds a bounded prompt with separately marked reply-parent context."""
    start = _timestamp(request.period_start)
    end = _timestamp(request.period_end)
    _validate_request(request, start, end)
    ordered = []
    authors: dict[str, str] = {}
    for message in messages:
        if not isinstance(message.id, str) or not message.id.strip():
            raise AgentError("Message IDs must be non-empty strings")
        if message.id in authors:
            raise AgentError("Message IDs must be unique within the chat")
        if not (isinstance(message.text, str)
                and isinstance(message.author, str)):
            raise AgentError("Message text and author must be strings")
        timestamp = _timestamp(message.timestamp)
        if not start <= timestamp < end:
            raise AgentError(
                "Message timestamp is outside the requested period"
            )
        ordered.append((timestamp, message))
        authors[message.id] = message.author.strip() or "неизвестен"
    if not ordered:
        return None

    ordered.sort(key=lambda pair: pair[0])
    period_ids = set(authors)
    parents = []
    if include_replies:
        for timestamp, message in ordered:
            parent = message.reply_parent
            if (
                parent is not None and parent.id == message.reply_to_message_id
                and parent.id not in authors
                and _timestamp(parent.timestamp) <= timestamp
            ):
                parents.append(_prompt_message(parent, include_replies=False))
                authors[parent.id] = parent.author.strip() or "неизвестен"

    context = {
        "chat_id": request.chat_id,
        "period": {"start": request.period_start, "end": request.period_end},
        "summary_type": request.summary_type,
        "student_request": request.user_request,
        "messages": [
            _prompt_message(message, include_replies=include_replies)
            for _, message in ordered
        ],
    }
    if parents:
        context["reply_parents"] = parents
    user_prompt = json.dumps(context, ensure_ascii=False)
    if len(user_prompt) > _MAX_CONTEXT_CHARS:
        raise AgentError(
            "Context is too large; select a shorter period",
            code="context_too_large",
        )
    return PreparedContext(user_prompt, authors, period_ids)


def _validate_request(
    request: SummaryRequest, start: datetime, end: datetime,
) -> None:
    if start >= end:
        raise AgentError("period_start must be earlier than period_end")
    if not isinstance(request.chat_id, str) or not request.chat_id.strip():
        raise AgentError("chat_id must be a non-empty string")
    if not isinstance(request.user_request, str):
        raise AgentError("user_request must be a string")
    if request.summary_type not in _SUMMARY_TYPES:
        raise AgentError("Unsupported summary type")


def empty_summary() -> SummaryResult:
    """Returns the result for a period with no usable messages."""
    return SummaryResult(
        overview="За указанный период сообщений нет.",
        homework=[], deadlines=[], key_points=[], uncertainties=[],
        has_messages=False,
    )


class Summarizer:
    def __init__(self, client: LLMClient, system_prompt: str | None = None) -> None:
        self.client = client
        self.system_prompt = system_prompt or files(__package__).joinpath(
            "system_prompt.txt"
        ).read_text(encoding="utf-8")

    def summarize(
        self, request: SummaryRequest, messages: list[Message] | None = None
    ) -> SummaryResult:
        """Summarizes a course or an explicit fixture through a sync client."""
        if messages is None:
            start = _timestamp(request.period_start).astimezone(timezone.utc)
            end = _timestamp(request.period_end).astimezone(timezone.utc)
            _validate_request(request, start, end)
            rows = db.get_messages_in_window(
                [int(request.chat_id)], start.isoformat(), end.isoformat(),
                include_reply_parents=True,
                limit_per_chat=MAX_CONTEXT_MESSAGES + 1,
            )
            messages = messages_from_rows(rows)
        context = prepare_context(request, messages)
        if context is None:
            return empty_summary()
        raw_result = self.client.complete(
            system_prompt=self.system_prompt, user_prompt=context.user_prompt,
        )
        return context.parse(raw_result)


def summary_cache_key(
    request: SummaryRequest, system_prompt: str,
    clients: Sequence[OpenRouterClient],
) -> str:
    """Identifies the exact prompt, model policy and normalized input."""
    request_parameters = asdict(request)
    request_parameters.pop("queue_claim")
    identity = {
        "request": request_parameters,
        "system_prompt": system_prompt,
        "providers": [
            {
                "options": client.generation_options(),
                "endpoint": client.base_url,
            }
            for client in clients
        ],
        "version": _SUMMARY_CACHE_VERSION,
    }
    return hashlib.sha256(
        json.dumps(identity, sort_keys=True).encode("utf-8")
    ).hexdigest()


def normalize_period(request: SummaryRequest) -> SummaryRequest:
    """Validates the half-open period and normalizes its timestamps to UTC."""
    start = _timestamp(request.period_start).astimezone(timezone.utc)
    end = _timestamp(request.period_end).astimezone(timezone.utc)
    _validate_request(request, start, end)
    return replace(
        request, period_start=start.isoformat(), period_end=end.isoformat()
    )


def summarize_cached(
    request: SummaryRequest, client: OpenRouterClient, store: storage.Storage,
    *, system_prompt: str | None = None,
) -> dict[str, Any]:
    """Returns a summary for an authorized course using the current revision.

    The caller checks Telegram membership before invoking this function and
    before delivering the result. The client belongs to this request.
    """
    request = normalize_period(request)
    start = _timestamp(request.period_start)
    end = _timestamp(request.period_end)
    chat_id = int(request.chat_id)
    summarizer = Summarizer(client, system_prompt)
    key = summary_cache_key(request, summarizer.system_prompt, (client,))
    if request.queue_claim is not None:
        return _summarize_shared(request, client, summarizer, store, key)
    revision, rows, cached = store.read_summary_input(
        chat_id, start, end, key, limit=MAX_CONTEXT_MESSAGES + 1,
    )
    if cached is not None:
        return cached
    payload = _summary_payload(summarizer, request, rows)
    # A provider may resolve an alias or return a different model.
    if client.response_model == client.model and payload["has_messages"]:
        store.publish_summary(chat_id, key, revision, payload)
    return payload


def _summarize_shared(
    request: SummaryRequest, client: OpenRouterClient, summarizer: Summarizer,
    store: storage.Storage, key: str,
) -> dict[str, Any]:
    assert request.queue_claim is not None
    request_id, claim_token = request.queue_claim
    chat_id = int(request.chat_id)
    start = _timestamp(request.period_start)
    end = _timestamp(request.period_end)
    lease_seconds = client.timeout + 5
    stop_at = time.monotonic() + lease_seconds + 5
    revision, rows, cached = store.read_summary_input(
        chat_id, start, end, key, limit=MAX_CONTEXT_MESSAGES + 1,
    )
    while time.monotonic() < stop_at:
        if cached is not None:
            return cached
        decision = store.summary_work.join(
            request_id, claim_token, chat_id, key, revision,
            lease_seconds=lease_seconds,
        )
        if decision.state == "refresh":
            revision, rows, cached = store.read_summary_input(
                chat_id, start, end, key, limit=MAX_CONTEXT_MESSAGES + 1,
            )
        elif decision.state == "owner":
            assert decision.work_id is not None and decision.token is not None
            _run_shared(
                store, decision.work_id, decision.token, client, summarizer,
                request, rows,
            )
        elif decision.state == "ready":
            assert decision.result is not None
            return decision.result
        elif decision.state in {"failed", "inactive"}:
            raise AgentError(
                "Shared summary unavailable",
                code=decision.error_code or "interrupted",
            )
        else:
            time.sleep(0.2)
    raise AgentError("Shared summary timed out", code="timeout")


def _run_shared(
    store: storage.Storage, work_id: int, token: str, client: OpenRouterClient,
    summarizer: Summarizer, request: SummaryRequest, rows: list[dict[str, Any]],
) -> None:
    try:
        payload = _summary_payload(summarizer, request, rows)
    except AgentError as error:
        store.summary_work.finish(work_id, token, error_code=error.code)
        return
    except Exception:
        # Release waiters before the worker boundary logs the unexpected error.
        store.summary_work.finish(work_id, token, error_code="unknown")
        raise
    store.summary_work.finish(
        work_id, token, result=payload,
        cacheable=(
            client.response_model == client.model and payload["has_messages"]
        ),
    )


def _summary_payload(
    summarizer: Summarizer, request: SummaryRequest, rows: list[dict[str, Any]],
) -> dict[str, Any]:
    messages = messages_from_rows(rows)
    return summary_payload(summarizer.summarize(request, messages))


def summary_payload(result: SummaryResult) -> dict[str, Any]:
    """Adds authors and an explicit empty-period flag for user interfaces."""
    payload = result.to_dict(include_authors=True)
    payload["has_messages"] = result.has_messages
    return payload


def messages_from_rows(rows: Sequence[Mapping[str, Any]]) -> list[Message]:
    """Converts storage rows and their same-course parents to model inputs."""
    if len(rows) > MAX_CONTEXT_MESSAGES:
        raise AgentError(
            "Too many messages; select a shorter period",
            code="context_too_large",
        )
    messages = []
    ordered = sorted(rows, key=lambda row: row["message_id"])
    for row in ordered:
        message = _message_from_row(row)
        if message is not None:
            messages.append(message)
    return messages


def _message_from_row(row: Mapping[str, Any]) -> Message | None:
    text = row.get("text")
    timestamp = normalize.utc_sort_key(row["date"])
    if not isinstance(text, str) or not text.strip() or timestamp is None:
        return None
    reply_id = row.get("reply_to_message_id")
    parent = row.get("reply_parent")
    return Message(
        id=str(row["message_id"]), timestamp=timestamp,
        author=str((row.get("author_name") or "").strip()
                   or row.get("author_id") or "Неизвестный автор"),
        text=text,
        reply_to_message_id=str(reply_id) if reply_id is not None else None,
        reply_parent=_message_from_row(parent) if parent is not None else None,
    )


def _timestamp(value: str) -> datetime:
    try:
        result = datetime.fromisoformat(value)
    except (ValueError, TypeError) as error:
        raise AgentError("Timestamps must use ISO 8601 with a timezone") from error
    if result.tzinfo is None:
        raise AgentError("Timestamps must include a timezone")
    return result


def _parse_result(raw_result: str, source_ids: set[str]) -> SummaryResult:
    try:
        data = json.loads(_strip_code_fence(raw_result))
    except json.JSONDecodeError as error:
        raise AgentError(
            "LLM returned invalid JSON "
            f"(line {error.lineno}, column {error.colno}, char {error.pos}: {error.msg})",
            code="invalid_response",
        ) from error
    if not isinstance(data, dict):
        raise AgentError("LLM result must be a JSON object", code="invalid_response")

    fields = {"overview", "homework", "deadlines", "key_points", "uncertainties"}
    if set(data) != fields:
        raise AgentError("LLM result has missing or unexpected fields", code="invalid_response")
    overview = _string(data, "overview")

    return SummaryResult(
        overview=overview,
        homework=[_parse_homework(item, source_ids) for item in _list(data, "homework")],
        deadlines=[_parse_deadline(item, source_ids) for item in _list(data, "deadlines")],
        key_points=[_parse_key_point(item, source_ids) for item in _list(data, "key_points")],
        uncertainties=[
            _parse_uncertainty(item, source_ids)
            for item in _list(data, "uncertainties")
        ],
    )


def _list(data: dict[str, Any], field: str) -> list[Any]:
    value = data[field]
    if not isinstance(value, list):
        raise AgentError(f"LLM result field '{field}' must be an array", code="invalid_response")
    return value


def _parse_homework(item: Any, source_ids: set[str]) -> Homework:
    item = _object(item, "homework item")
    return Homework(
        title=_string(item, "title"),
        description=_string(item, "description"),
        deadline=_optional_string(item, "deadline"),
        source_message_ids=_source_ids(item, source_ids),
    )


def _parse_deadline(item: Any, source_ids: set[str]) -> Deadline:
    item = _object(item, "deadline item")
    return Deadline(
        title=_string(item, "title"),
        deadline=_string(item, "deadline"),
        source_message_ids=_source_ids(item, source_ids),
    )


def _parse_key_point(item: Any, source_ids: set[str]) -> KeyPoint:
    item = _object(item, "key point")
    return KeyPoint(
        text=_string(item, "text"),
        source_message_ids=_source_ids(item, source_ids),
    )


def _parse_uncertainty(item: Any, source_ids: set[str]) -> Uncertainty:
    item = _object(item, "uncertainty")
    return Uncertainty(
        text=_string(item, "text"),
        source_message_ids=_source_ids(item, source_ids),
    )


def _object(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise AgentError(f"LLM result contains an invalid {name}", code="invalid_response")
    return value


def _string(item: dict[str, Any], field: str) -> str:
    value = item.get(field)
    if not isinstance(value, str) or not value.strip():
        raise AgentError(f"LLM result field '{field}' must be a non-empty string", code="invalid_response")
    return value


def _optional_string(item: dict[str, Any], field: str) -> str | None:
    if field not in item:
        raise AgentError(f"LLM result field '{field}' is required", code="invalid_response")
    value = item[field]
    if value is not None and (not isinstance(value, str) or not value.strip()):
        raise AgentError(f"LLM result field '{field}' must be a string or null", code="invalid_response")
    return value


def _source_ids(item: dict[str, Any], source_ids: set[str]) -> list[str]:
    value = item.get("source_message_ids")
    if not isinstance(value, list) or not value or not all(
        isinstance(item_id, str) for item_id in value
    ):
        raise AgentError("source_message_ids must be a non-empty array of strings", code="invalid_sources")
    unknown = set(value) - source_ids
    if unknown:
        raise AgentError(f"LLM result references unknown message IDs: {sorted(unknown)}", code="invalid_sources")
    return value


def _strip_code_fence(value: str) -> str:
    value = value.strip()
    if value.startswith("```") and value.endswith("```"):
        lines = value.splitlines()
        return "\n".join(lines[1:-1]).strip()
    return value
