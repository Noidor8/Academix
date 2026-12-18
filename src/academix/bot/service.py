"""Validates course requests and maps generation errors for the Telegram UI."""

import asyncio
import logging
import sqlite3
from typing import Any

from academix.bot import errors
from academix.bot import integration
from academix.bot import validation
from academix_agent import agent


logger = logging.getLogger(__name__)
SummaryError = errors.SummaryError


async def create_summary(
    request: dict[str, Any], *, timeout: float | None = None,
) -> dict[str, Any]:
    """Returns the validated result for one authorized course."""
    validated = validation.validate_request(request)
    validated["summary_type"] = request.get("summary_type", "full")
    if timeout is None:
        remaining = integration.remaining_time()
        timeout = 60 if remaining is None else remaining
    try:
        async with asyncio.timeout(timeout):
            result = await integration.call_agent(validated)
            if not isinstance(result, dict):
                raise errors.SummaryError("invalid_response")
            return result
    except TimeoutError:
        integration.request_retry()
        raise errors.SummaryError("timeout") from None
    except sqlite3.Error:
        integration.request_retry()
        raise errors.SummaryError("database") from None
    except NotImplementedError:
        raise errors.SummaryError("unavailable") from None
    except errors.SummaryError:
        raise
    except agent.AgentError as error:
        if error.code == "shared_pending":
            integration.wait_for_shared_work()
            raise errors.SummaryError("timeout") from None
        if error.code in agent.TEMPORARY_ERRORS:
            integration.request_retry(error.retry_after)
        raise errors.SummaryError(error.code) from None
    except Exception as error:
        logger.warning("Ошибка интеграции: %s", type(error).__name__)
        raise errors.SummaryError("unknown") from None
