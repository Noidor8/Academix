import asyncio
import logging
import os
from contextlib import suppress
from functools import partial
from pathlib import Path

from aiogram import Bot, Dispatcher
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.utils.token import TokenValidationError

from .config import load_config
from .handlers import build_router, generate_summary
from .request_queue import RequestQueue
from academix.db.storage import DEFAULT_DB_PATH
from academix.telegram.receiver import run


async def main() -> None:
    config = load_config()
    bot = Bot(token=config["token"], session=AiohttpSession(proxy=config.get("proxy"), timeout=40))
    dispatcher = Dispatcher(storage=MemoryStorage())
    db_path = Path(os.environ.get("ACADEMIX_DB", DEFAULT_DB_PATH))
    queue = RequestQueue(db_path.with_suffix(".requests.sqlite3"))
    dispatcher.include_router(build_router(config, queue))
    worker = None
    try:
        await queue.initialize()
        await queue.recover()
        worker = asyncio.create_task(queue.run(bot, partial(generate_summary, zone=config["timezone"])))
        await run(bot, dispatcher)
    finally:
        if worker:
            worker.cancel()
            with suppress(asyncio.CancelledError):
                await worker
        await dispatcher.storage.close()
        await bot.session.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s: %(name)s: %(message)s")
    try:
        asyncio.run(main())
    except (ValueError, TokenValidationError):
        raise SystemExit("Проверьте BOT_TOKEN, BOT_TIMEZONE и подключение Telegram.") from None
