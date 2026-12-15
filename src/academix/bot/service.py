import asyncio
import logging
import sqlite3

from academix_agent import agent

from . import integration
from .errors import SummaryError
from .validation import validate_request


logger = logging.getLogger(__name__)


async def create_summary(request: dict, *, timeout: float = 60) -> dict:
    validated = validate_request(request)
    validated["summary_type"] = request.get("summary_type", "full")
    try:
        async with asyncio.timeout(timeout):
            result = await integration.call_agent(validated)
            if result is None:
                return {}
            if not isinstance(result, dict):
                raise SummaryError("invalid_response")
            return result
    except TimeoutError:
        raise SummaryError("timeout") from None
    except sqlite3.Error:
        raise SummaryError("database") from None
    except NotImplementedError:
        raise SummaryError("unavailable") from None
    except SummaryError:
        raise
    except agent.AgentError as error:
        raise SummaryError(error.code) from None
    except Exception as error:
        logger.warning("Ошибка интеграции: %s", type(error).__name__)
        raise SummaryError("unknown") from None
